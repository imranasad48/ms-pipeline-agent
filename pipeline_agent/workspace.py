"""The workspace: one folder outside the system repo that holds everything for one dataset/environment.

    workspace.yaml   settings (name, data_root, timezone, user, warehouse, airflow, alerts, limits,
                     restricted_files)
    thresholds.yaml  optional overrides of the package's generic detection thresholds (global or
                     per source); dataset-specific settings live in the contracts
    pipelines/       generated pipeline packages + DAG files (Airflow's DAG content)
    contracts/       the data contracts, v2 (docs/contract.md)
    learned/         values learned from the data by `pa learn`, one <source_id>.yaml per source
    proposals/       healing proposal records + index.json (tracked)
    history/         generation_history.jsonl
    state/           incident db, alert ledger + outbox, generation jobs, proposal working copies,
                     Airflow run snapshot, status files            (git-ignored)
    warehouse/  logs/  airflow/                                      (git-ignored)

Resolution everywhere: an explicit path (--workspace), else $PA_WORKSPACE, else the nearest
workspace.yaml at or above the current directory, else a clear error.

Inside the Airflow containers the same workspace is mounted at other paths; PA_DATA_ROOT and
PA_WAREHOUSE override the two host paths that workspace.yaml records.
"""
from __future__ import annotations

import fnmatch
import os
import re
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path

import yaml

WORKSPACE_FILE = "workspace.yaml"
ENV_VAR = "PA_WORKSPACE"

GITIGNORE = """\
# runtime state: never tracked (see workspace.yaml for what is)
state/
warehouse/
logs/
airflow/
secrets.env
__pycache__/
*.pyc
.DS_Store
"""

DEFAULTS: dict = {
    "timezone": "UTC",
    "warehouse": "warehouse/warehouse.db",
    "restricted_files": [],
    "airflow": {"image": "apache/airflow:2.10.4", "webserver_port": 8080,
                "admin_user": "admin", "admin_password": "admin", "extra_pip": ["openpyxl"]},
    "dashboard": {"port": 8099},
    # Grafana (brief X3): a container of this workspace's Docker stack, on this computer only; the
    # image and its one plugin are pinned in dashboards/grafana.py
    "grafana": {"enabled": True, "port": 3000, "memory": "384m"},
    "alerts": {"enabled": True, "backend": "file", "dashboard_url": None, "scan_seconds": 30,
               "digest_time": "08:00",        # the daily digest, local time ("off": none)
               "smtp": {"host": None, "port": 587, "user": None, "from": None, "to": None}},
    "limits": {"generation_time_limit_min": 40, "heal_time_limit_min": 30, "verify_time_limit_min": 30,
               "heal_max_attempts": 2, "agent_jobs": 1,
               # heal_time_limit_min is how long a repair may show no sign of work (then it hangs); one that works
               # goes on, up to heal_most_min in all: a proof takes as long as its tables take to load
               "heal_most_min": 240,
               # how many of one proposal's test loads may run at the same moment (each is a process of
               # its own plus dbt's): 1 runs them one after another
               "test_loads_at_once": 3},
    # detection starts when a file is ready (pipeline_agent/readiness.py); the timed pass is for what
    # only the clock can tell (missing, late, silent, incomplete past tolerance) and a safety net
    "detection": {"interval_minutes": 15, "settle_seconds": 10, "trigger_on_ready": True, "watch_seconds": 2,
                  "coalesce_seconds": 3, "max_wait_seconds": 30},
    # a pipeline is run as soon as a detection pass has evaluated newly ready files of its sources
    # (unless its load is held); its own schedule stays as the safety net. Parsed files are kept
    # between runs for parse_cache_days after their last use (runtime/cache.py)
    "loads": {"on_arrival": True, "parse_cache_days": 30},
}


class WorkspaceError(SystemExit):
    """No usable workspace (exits with a readable message when uncaught)."""


def _merge(base: dict, over: dict) -> dict:
    out = dict(base)
    for k, v in (over or {}).items():
        out[k] = _merge(base[k], v) if isinstance(v, dict) and isinstance(base.get(k), dict) else v
    return out


@dataclass(frozen=True)
class Workspace:
    root: Path
    cfg: dict = field(default_factory=dict, hash=False, compare=False)

    # ------------------------------------------------------------ settings
    @property
    def name(self) -> str:
        return str(self.cfg.get("name") or self.root.name)

    @property
    def data_root(self) -> Path:
        env = os.environ.get("PA_DATA_ROOT")
        if env:
            return Path(env)
        raw = self.cfg.get("data_root")
        if not raw:
            raise WorkspaceError(f"{self.root / WORKSPACE_FILE}: data_root is not set")
        return self._abs(raw)

    @property
    def timezone(self) -> str:
        return str(self.cfg.get("timezone") or "UTC")

    @property
    def user(self) -> str:
        """Actor name for decisions and jobs: $PIPELINE_AGENT_USER, else workspace.yaml `user`,
        else the OS user."""
        env = os.environ.get("PIPELINE_AGENT_USER")
        if env:
            return env
        if self.cfg.get("user"):
            return str(self.cfg["user"])
        return full_name()

    @property
    def local_warehouse(self) -> Path:
        """The file of the local storage's live area (pipeline_agent/runtime/storage)."""
        env = os.environ.get("PA_WAREHOUSE")
        return Path(env) if env else self._abs(self.cfg.get("warehouse") or DEFAULTS["warehouse"])

    @property
    def warehouse_dir(self) -> Path:
        """The folder on this machine that holds the workspace's warehouse files: the local
        storage's areas, and the companion files of a storage that lives elsewhere."""
        return self.local_warehouse.parent

    @property
    def storage(self):
        """The storage of the live area (the workspace's backend: workspace.yaml `storage`)."""
        from .runtime.storage import workspace as SW
        return SW.live(self)

    @property
    def warehouse(self):
        """The ADDRESS of the live area's storage: the local file, or what names the workspace's
        tables elsewhere. Only pipeline_agent/runtime/storage opens it (``open_storage``)."""
        return self.storage.address

    @property
    def restricted_files(self) -> tuple:
        return tuple(str(p) for p in (self.cfg.get("restricted_files") or []))

    @property
    def data_description(self) -> str:
        """Optional plain-language description of the data root given to the generation agent."""
        return str(self.cfg.get("data_description") or "").strip()

    @property
    def airflow(self) -> dict:
        return _merge(DEFAULTS["airflow"], self.cfg.get("airflow") or {})

    @property
    def dashboard_port(self) -> int:
        return int(_merge(DEFAULTS["dashboard"], self.cfg.get("dashboard") or {})["port"])

    @property
    def grafana(self) -> dict:
        return _merge(DEFAULTS["grafana"], self.cfg.get("grafana") or {})

    @property
    def alerts(self) -> dict:
        a = _merge(DEFAULTS["alerts"], self.cfg.get("alerts") or {})
        a["dashboard_url"] = a.get("dashboard_url") or f"http://localhost:{self.dashboard_port}"
        return a

    @property
    def limits(self) -> dict:
        return _merge(DEFAULTS["limits"], self.cfg.get("limits") or {})

    @property
    def detection(self) -> dict:
        return _merge(DEFAULTS["detection"], self.cfg.get("detection") or {})

    @property
    def loads(self) -> dict:
        return _merge(DEFAULTS["loads"], self.cfg.get("loads") or {})

    @property
    def evaluation_dir(self) -> Path | None:
        raw = self.cfg.get("evaluation_dir")
        return self._abs(raw) if raw else None

    # --------------------------------------------------------------- layout
    def _abs(self, p) -> Path:
        p = Path(os.path.expanduser(str(p)))
        return p if p.is_absolute() else self.root / p

    pipelines = property(lambda self: self.root / "pipelines")
    contracts = property(lambda self: self.root / "contracts")
    learned = property(lambda self: self.root / "learned")
    policy_dir = property(lambda self: self.root / "policy")                  # what a person decided (treatment.py, normal.py)

    @property
    def thresholds(self) -> Path:
        """The workspace's own numbers. A run inside Airflow reads the copy the service shares (share_thresholds):
        the file itself is mounted there alone, and is gone for the container once an editor replaces it."""
        copy = self.internal_dir / "thresholds.yaml"
        return copy if os.environ.get("PA_IN_CONTAINER") and copy.is_file() else self.root / "thresholds.yaml"

    proposals = property(lambda self: self.root / "proposals")
    history = property(lambda self: self.root / "history" / "generation_history.jsonl")
    state = property(lambda self: self.root / "state")
    incidents_db = property(lambda self: self.root / "state" / "incidents.db")
    alerts_db = property(lambda self: self.root / "state" / "alerts.db")
    outbox = property(lambda self: self.root / "state" / "outbox")
    jobs = property(lambda self: self.root / "state" / "jobs")
    proposals_work = property(lambda self: self.root / "state" / "proposals")
    airflow_snapshot = property(lambda self: self.root / "state" / "airflow_runs.json")
    replay_db = property(lambda self: self.root / "state" / "replay.db")      # offline `pa detect run|replay`
    runtime_scratch = property(lambda self: self.root / "state" / "runtime")  # the one state folder Airflow writes
    internal_dir = property(lambda self: self.root / "state" / "internal")    # internal API address and token
    service_log = property(lambda self: self.root / "logs" / "service.log")
    clock_file = property(lambda self: self.root / "clock.yaml")
    service_file = property(lambda self: self.root / "state" / "service.json")
    site = property(lambda self: self.root / "state" / "site")
    logs = property(lambda self: self.root / "logs")
    airflow_dir = property(lambda self: self.root / "airflow")
    secrets_file = property(lambda self: self.root / "secrets.env")

    def ensure_dirs(self) -> None:
        for d in (self.pipelines, self.contracts, self.learned, self.proposals, self.history.parent,
                  self.state, self.warehouse_dir, self.logs, self.airflow_dir):
            d.mkdir(parents=True, exist_ok=True)

    def is_restricted(self, path) -> bool:
        return is_restricted(path, self.restricted_files)

    def apply_timezone(self) -> None:
        """Make naive local times (file mtimes) mean the workspace's timezone in this process."""
        if os.environ.get("TZ") != self.timezone:
            os.environ["TZ"] = self.timezone
            if hasattr(time, "tzset"):
                time.tzset()


# ------------------------------------------------------------------ restricted files
def is_restricted(path, patterns) -> bool:
    """True if the file NAME (or the whole path) matches one of the glob patterns. Names only:
    nothing is opened."""
    if not patterns:
        return False
    p = str(path)
    name = Path(p).name
    return any(fnmatch.fnmatch(name, pat) or fnmatch.fnmatch(p, pat) for pat in patterns)


def restricted_tokens(patterns) -> tuple:
    """Literal stems of the patterns ('error_manifest.*' -> 'error_manifest'), used to withhold
    log lines that mention a restricted file."""
    out = []
    for pat in patterns or ():
        parts = [s for s in re.split(r"[*?\[\]]", Path(str(pat)).name) if s.strip(".")]
        if parts:
            out.append(max(parts, key=len).strip("."))
    return tuple(t for t in out if t)


def mentions_restricted(text: str, patterns) -> bool:
    low = text.lower()
    return any(t.lower() in low for t in restricted_tokens(patterns))


# ---------------------------------------------------------------------- resolution
def write_settings(root, text: str) -> None:
    """Write workspace.yaml IN PLACE: the same file, new contents. A running Airflow mounts this
    one file into its containers; replacing it with another file (write a copy, rename it over)
    leaves the containers holding a file that is gone, and every DAG then fails to load until
    Airflow is restarted. The text is complete before the file is opened, so the moment in which
    the file is short is as brief as a write can be."""
    f = Path(root) / WORKSPACE_FILE
    data = text.encode("utf-8")
    with open(f, "r+b" if f.exists() else "wb") as h:
        h.seek(0)
        h.write(data)
        h.truncate()
        h.flush()
        os.fsync(h.fileno())


def share_thresholds(root) -> bool:
    """Give a run inside Airflow the thresholds as they are now, in the folder it is given for this (at the start
    of the service and whenever the file has changed). True when something was new."""
    src, dst = Path(root) / "thresholds.yaml", Path(root) / "state" / "internal" / "thresholds.yaml"
    try:
        text = src.read_text()
    except OSError:
        return False
    if dst.is_file() and dst.read_text() == text:
        return False
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_name(f".{dst.name}.{os.getpid()}")
    tmp.write_text(text)
    os.replace(tmp, dst)
    return True


def load(root) -> Workspace:
    root = Path(root).expanduser().resolve()
    f = root / WORKSPACE_FILE
    if not f.is_file():
        raise WorkspaceError(f"not a workspace (no {WORKSPACE_FILE}): {root}")
    cfg = yaml.safe_load(f.read_text()) or {}
    if not isinstance(cfg, dict):
        raise WorkspaceError(f"{f}: expected a mapping")
    return Workspace(root, cfg)


def find(start=None) -> Path | None:
    d = Path(start or os.getcwd()).resolve()
    for p in (d, *d.parents):
        if (p / WORKSPACE_FILE).is_file():
            return p
    return None


def resolve(explicit=None) -> Workspace:
    """--workspace, else $PA_WORKSPACE, else search upward from the cwd, else a clear error."""
    if explicit:
        return load(explicit)
    env = os.environ.get(ENV_VAR)
    if env:
        return load(env)
    found = find()
    if found:
        return load(found)
    raise WorkspaceError("no workspace: pass --workspace PATH, set $PA_WORKSPACE, or run inside a "
                         "workspace folder (create one with `pa init PATH --data-root DIR`)")


def resolve_or_none(explicit=None) -> Workspace | None:
    try:
        return resolve(explicit)
    except WorkspaceError:
        return None


# ----------------------------------------------------------------------------- init
def init(path, data_root, name: str | None = None, timezone: str | None = None,
         user: str | None = None, restricted_files=(), extra: dict | None = None,
         git: bool = True) -> Workspace:
    """Create a workspace folder (refuses to overwrite an existing workspace.yaml)."""
    root = Path(path).expanduser().resolve()
    data = Path(data_root).expanduser().resolve()
    if (root / WORKSPACE_FILE).exists():
        raise WorkspaceError(f"{root} is already a workspace")
    if not data.is_dir():
        raise WorkspaceError(f"data root is not a directory: {data}")
    repo = Path(__file__).resolve().parent.parent
    if root == repo or repo in root.parents:
        raise WorkspaceError("a workspace must live outside the system repository")
    root.mkdir(parents=True, exist_ok=True)
    cfg = {"name": name or root.name, "data_root": str(data),
           "timezone": timezone or _local_timezone(), "warehouse": DEFAULTS["warehouse"]}
    cfg["user"] = user or full_name()      # the person's full name (brief X3, 1.5); Settings > People changes it
    cfg["restricted_files"] = list(restricted_files)
    cfg.update({k: v for k, v in DEFAULTS.items() if k in ("airflow", "dashboard", "alerts", "limits", "detection")})
    cfg.update(extra or {})
    (root / WORKSPACE_FILE).write_text(
        "# pipeline-agent workspace. Everything this dataset produces lives in this folder.\n"
        "# data_root is read-only to every component; restricted_files are never read by any\n"
        "# agent or component (glob patterns on file names).\n"
        + yaml.safe_dump(cfg, sort_keys=False))
    if not (root / "thresholds.yaml").exists():
        from .detection.config import starter
        (root / "thresholds.yaml").write_text(
            starter())
    ws = load(root)
    ws.ensure_dirs()
    for d in (ws.pipelines, ws.contracts, ws.learned, ws.proposals, ws.history.parent):
        keep = d / ".gitkeep"
        if not any(d.iterdir()):
            keep.write_text("")
    if not (root / ".gitignore").exists():
        (root / ".gitignore").write_text(GITIGNORE)
    if git and not (root / ".git").exists():
        subprocess.run(["git", "init", "-q"], cwd=root, check=False)
    return ws


def _local_timezone() -> str:
    """IANA name of THIS COMPUTER's timezone (the /etc/localtime link of macOS and Linux), else TZ,
    else UTC. The link comes first: a running service sets TZ to its own workspace's zone
    (apply_timezone), and a workspace added from it must not take that zone (brief X4, 3.5)."""
    try:
        target = os.path.realpath("/etc/localtime")
        if "zoneinfo/" in target:
            return target.split("zoneinfo/", 1)[1]
    except OSError:
        pass
    if os.environ.get("TZ"):
        return os.environ["TZ"]
    return "UTC"


def local_timezone() -> str:
    return _local_timezone()


def full_name() -> str:
    """The person's full name as this computer knows it (the account's full name; brief X3, 1.5),
    else the account name."""
    try:
        import pwd
        name = (pwd.getpwuid(os.getuid()).pw_gecos or "").split(",")[0].strip()
        if name:
            return name
    except Exception:                                                 # noqa: BLE001
        pass
    try:
        import getpass
        return getpass.getuser()
    except Exception:                                                 # noqa: BLE001
        return "unknown"
