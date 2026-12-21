"""Generate and drive the workspace's Airflow (docker compose), from a template in this package.

`write(ws)` writes <ws>/airflow/docker-compose.yaml and <ws>/airflow/.env. The compose project is
named after the workspace, so each workspace has its own metadata database volume.

Container layout (host -> container):
    <ws>/pipelines           -> /opt/airflow/dags/pipelines   (ro; on PYTHONPATH: DAGs import <pid>.pipeline)
    package airflow/dags     -> /opt/airflow/dags/system      (ro; system DAGs: detection_watch, smoke_test)
    package pipeline_agent   -> /opt/pa/lib/pipeline_agent    (ro; on PYTHONPATH)
    data_root                -> /opt/pa/data                  (ro)  = DATA_ROOT = PA_DATA_ROOT
    <warehouse dir>          -> /opt/pa/warehouse             (ro)  WAREHOUSE_DB = PA_WAREHOUSE; the service
                                                                   writes it (runtime/storage/owner.py)
    <ws>/workspace.yaml, thresholds.yaml, contracts/, learned/ -> /opt/pa/workspace/... (ro)
    <ws>/state               -> /opt/pa/workspace/state       (rw; incidents.db, airflow_runs.json)
    <ws>/logs/airflow        -> /opt/airflow/logs             (rw)

DATA_ROOT and WAREHOUSE_DB are set for every task, so generated pipelines read the workspace data
root and write the workspace warehouse whatever defaults their code carries (fixes: pipelines read a
different copy than detection; detection in the container could not find the warehouse).
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

import json
import re
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import yaml

PKG = Path(__file__).resolve().parent.parent           # the pipeline_agent package
SYSTEM_DAGS = Path(__file__).resolve().parent / "dags"
TEMPLATE = Path(__file__).resolve().parent / "compose.yaml.tmpl"
from ..dashboards import grafana as GF                     # noqa: E402  (Grafana's pins and files)
C_WS = "/opt/pa/workspace"
C_DATA = "/opt/pa/data"
C_WAREHOUSE_DIR = "/opt/pa/warehouse"


# ------------------------------------------------------------------ the image, and dbt in it
# The stock Airflow image holds no dbt. A workspace with a dbt pipeline (docs/dbt.md) runs Airflow
# from an image derived from it that adds ONE thing: dbt in an environment of its own
# (/opt/pa-dbt), so nothing Airflow itself imports changes. A workspace without one keeps the
# stock image, and its compose file is byte for byte what it was.
BASE_IMAGE = "apache/airflow:2.10.4"
DBT_HOME = "/opt/pa-dbt"
DBT_PINS = ("dbt-core==1.11.17", "dbt-bigquery==1.12.5", "dbt-duckdb==1.11.1")     # as requirements-dbt.txt


def has_dbt_pipelines(ws) -> bool:
    from ..contracts import kinds as K
    for f in sorted(Path(ws.contracts).glob("*.yaml")):
        try:
            raw = yaml.safe_load(f.read_text())
        except (OSError, yaml.YAMLError):
            continue
        if isinstance(raw, dict) and "orchestration" in raw and K.is_dbt(raw):
            return True
    return False


def wants_dbt(ws) -> bool:
    """Does this workspace's Airflow need dbt: it has a dbt pipeline, or a person turned dbt on
    (`pa dbt enable`) so that one can be made."""
    return bool((getattr(ws, "cfg", None) or {}).get("dbt", {}).get("enabled")) or has_dbt_pipelines(ws)


def dockerfile(base: str) -> str:
    return (f"FROM {base}\n"
            "USER root\n"
            f"RUN mkdir -p {DBT_HOME} && chown airflow:0 {DBT_HOME}\n"
            "USER airflow\n"
            f"RUN python -m venv {DBT_HOME} \\\n"
            f" && PIP_USER=false {DBT_HOME}/bin/pip install --no-cache-dir {' '.join(DBT_PINS)} \\\n"
            f" && PIP_USER=false {DBT_HOME}/bin/pip freeze > {DBT_HOME}/installed.txt\n")


def image(ws) -> str:
    """The image this workspace's Airflow runs: the one its settings name, or, when it has a dbt
    pipeline, that image with dbt added."""
    import hashlib
    base = ws.airflow.get("image", BASE_IMAGE)
    if not wants_dbt(ws):
        return base
    return "pa-airflow-dbt:" + hashlib.sha1(dockerfile(base).encode()).hexdigest()[:12]


def ensure_image(ws, log=print) -> bool:
    """Build the image with dbt when this workspace needs it and this machine does not have it."""
    name = image(ws)
    base = ws.airflow.get("image", BASE_IMAGE)
    if name == base:
        return True
    if subprocess.run(["docker", "image", "inspect", name], capture_output=True, timeout=60).returncode == 0:
        return True
    log(f"airflow: this workspace has a dbt pipeline: building the image {name} ({base} plus "
        f"{', '.join(DBT_PINS)} in {DBT_HOME}); this takes a few minutes the first time ...")
    import tempfile
    with tempfile.TemporaryDirectory() as empty:
        (Path(empty) / "Dockerfile").write_text(dockerfile(base))
        p = subprocess.run(["docker", "build", "-t", name, empty], capture_output=True, text=True, timeout=3600,
                           stdin=subprocess.DEVNULL)
    if p.returncode != 0:
        log("airflow: the image could not be built:\n" + "\n".join((p.stderr or p.stdout).splitlines()[-15:]))
        return False
    log(f"airflow: image {name} built")
    return True


def project_name(ws) -> str:
    return "pa-" + (re.sub(r"[^a-z0-9_-]+", "-", ws.name.lower()).strip("-") or "workspace")


def compose_file(ws) -> Path:
    return ws.airflow_dir / "docker-compose.yaml"


def render(ws) -> str:
    af = ws.airflow
    wh = ws.local_warehouse
    port = int(af.get("webserver_port", 8080))
    extra_pip = " ".join(af.get("extra_pip") or [])
    subs = {
        "PROJECT": project_name(ws),
        "IMAGE": image(ws),
        "EXTRA_PIP": extra_pip,
        "TZ": ws.timezone,
        "WS_YAML": str(ws.root / "workspace.yaml"),
        "WS_THRESHOLDS": str(ws.thresholds),
        "WS_CONTRACTS": str(ws.contracts),
        "WS_LEARNED": str(ws.learned),
        "WS_RUNTIME": str(ws.runtime_scratch),
        "WS_INTERNAL": str(ws.internal_dir),
        "PIPELINES": str(ws.pipelines),
        "SYSTEM_DAGS": str(SYSTEM_DAGS),
        "PACKAGE": str(PKG),
        "DATA_ROOT": str(ws.data_root),
        "WAREHOUSE_DIR": str(wh.parent),
        "WAREHOUSE_DB": f"{C_WAREHOUSE_DIR}/{wh.name}",
        "LOGS": str(ws.logs / "airflow"),
        "PORT": str(port),
        "ADMIN_USER": str(af.get("admin_user", "admin")),
        "ADMIN_PASSWORD": str(af.get("admin_password", "admin")),
        "GRAFANA_IMAGE": GF.image_ref(),
        "GRAFANA_PORT": str(int(ws.grafana["port"])),
        "GRAFANA_MEMORY": str(ws.grafana["memory"]),
        "GRAFANA_GOMEMLIMIT": _gomem(str(ws.grafana["memory"])),
        "GRAFANA_PLUGIN": f"{GF.PLUGIN}@{GF.PLUGIN_VERSION}",
        "GRAFANA_PROVISIONING": str(GF.folder(ws.root) / "provisioning"),
        "GRAFANA_DASHBOARDS": str(GF.dashboards_dir(ws.root)),
    }
    text = TEMPLATE.read_text()
    for k, v in subs.items():
        text = text.replace("@@" + k + "@@", json.dumps(v) if k not in ("PROJECT", "PORT", "GRAFANA_PORT") else v)
    yaml.safe_load(text)                      # fail here, not in docker, if the result is not YAML
    return text


def _gomem(limit: str) -> str:
    """Go's soft memory limit for Grafana: 80 % of the container's limit (``384m`` -> ``307MiB``)."""
    import re as _re
    m = _re.fullmatch(r"(\d+)([mg])", limit.strip().lower())
    mib = int(m.group(1)) * (1024 if m.group(2) == "g" else 1) if m else 384
    return f"{int(mib * 0.8)}MiB"


def services(ws) -> list:
    """The long-running containers `pa up` starts: Airflow's, and Grafana when it is enabled."""
    return ["postgres", "airflow-webserver", "airflow-scheduler"] + (["grafana"] if ws.grafana.get("enabled", True) else [])


def write(ws) -> Path:
    """(Re)generate the compose file. Creates the host folders the mounts need."""
    for d in (ws.pipelines, ws.contracts, ws.learned, ws.state, ws.runtime_scratch, ws.internal_dir,
              ws.warehouse_dir, ws.logs / "airflow", ws.airflow_dir):
        d.mkdir(parents=True, exist_ok=True)
    if not ws.thresholds.exists():
        ws.thresholds.write_text("{}\n")
    GF.write_provisioning(ws)
    f = compose_file(ws)
    f.write_text(render(ws))
    (ws.airflow_dir / ".env").write_text(f"COMPOSE_PROJECT_NAME={project_name(ws)}\n")
    return f


# ------------------------------------------------------------------ docker
def docker_cmd(ws, *args) -> list:
    return ["docker", "compose", "-f", str(compose_file(ws)), "-p", project_name(ws), *args]


def run(ws, *args, timeout: float = 600, capture: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(docker_cmd(ws, *args), cwd=str(ws.airflow_dir), stdin=subprocess.DEVNULL,
                          capture_output=capture, text=True, timeout=timeout)


def docker_ready() -> bool:
    try:
        return subprocess.run(["docker", "info"], capture_output=True, timeout=20).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def ensure_docker(log=print, wait_s: float = 180) -> bool:
    """Docker daemon up; on macOS, start Docker Desktop if it is installed and not running."""
    if docker_ready():
        return True
    if not shutil.which("docker"):
        log("docker: the docker CLI is not installed")
        return False
    if sys.platform == "darwin" and Path("/Applications/Docker.app").exists():
        log("docker: starting Docker Desktop ...")
        subprocess.run(["open", "-a", "Docker"], check=False)
        end = time.monotonic() + wait_s
        while time.monotonic() < end:
            if docker_ready():
                return True
            time.sleep(3)
    log("docker: the Docker daemon is not running")
    return False


def health_url(ws) -> str:
    return f"http://localhost:{int(ws.airflow.get('webserver_port', 8080))}/health"


def health(ws) -> dict | None:
    try:
        with urllib.request.urlopen(health_url(ws), timeout=3) as r:
            return json.loads(r.read().decode())
    except Exception:
        return None


def healthy(ws) -> bool:
    h = health(ws) or {}
    return all((h.get(k) or {}).get("status") == "healthy" for k in ("metadatabase", "scheduler"))


def wait_healthy(ws, timeout: float = 420, log=print) -> bool:
    end = time.monotonic() + timeout
    last = 0.0
    while time.monotonic() < end:
        if healthy(ws):
            return True
        if time.monotonic() - last > 30:
            log("airflow: waiting for the webserver and scheduler to report healthy ...")
            last = time.monotonic()
        time.sleep(3)
    return False


def initialised_marker(ws) -> Path:
    return ws.airflow_dir / ".initialised"


def up(ws, log=print) -> bool:
    """Generate the files, init the metadata DB once, start Airflow, wait until healthy."""
    f = write(ws)
    log(f"airflow: compose file {f} (project {project_name(ws)})")
    if not ensure_docker(log):
        return False
    if not ensure_image(ws, log):
        return False
    if not initialised_marker(ws).exists():
        log("airflow: first start: migrating the metadata database and creating the admin user ...")
        p = run(ws, "run", "--rm", "airflow-init", timeout=900)
        if p.returncode != 0:
            log("airflow: init failed:\n" + "\n".join((p.stderr or p.stdout).splitlines()[-15:]))
            return False
        initialised_marker(ws).write_text(time.strftime("%Y-%m-%dT%H:%M:%S%z") + "\n")
    p = run(ws, "up", "-d", *services(ws), timeout=900)
    if p.returncode != 0:
        log("airflow: docker compose up failed:\n" + "\n".join((p.stderr or p.stdout).splitlines()[-15:]))
        return False
    if not wait_healthy(ws, log=log):
        log(f"airflow: not healthy after waiting; see `docker compose -f {f} logs`")
        return False
    log(f"airflow: healthy  http://localhost:{int(ws.airflow.get('webserver_port', 8080))}"
        f"  (login {ws.airflow.get('admin_user', 'admin')}/{ws.airflow.get('admin_password', 'admin')})")
    if ws.grafana.get("enabled", True):
        end = time.monotonic() + 180
        while time.monotonic() < end and not GF.state(ws)["up"]:
            time.sleep(3)
        g = GF.state(ws)
        log(f"grafana: {'up' if g['up'] else 'NOT answering yet'}  {g['url']}  (no sign-in: anyone on this computer "
            f"can open it)  {_count(g['dashboards'], 'dashboard')}")
    return True


def stop(ws, log=print) -> bool:
    if not compose_file(ws).exists():
        log("airflow: no compose file in this workspace (never started)")
        return True
    if not docker_ready():
        log("airflow: docker is not running; nothing to stop")
        return True
    p = run(ws, "stop", timeout=300)
    log("airflow: stopped" if p.returncode == 0 else "airflow: stop failed: " + (p.stderr or "").strip()[-400:])
    return p.returncode == 0


def ps(ws) -> list:
    """[{Service, State, Health}] of this workspace's containers ([] if none / docker down)."""
    if not compose_file(ws).exists() or not docker_ready():
        return []
    p = run(ws, "ps", "--all", "--format", "json", timeout=60)
    if p.returncode != 0:
        return []
    out = []
    for line in p.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
        except ValueError:
            continue
        for d in doc if isinstance(doc, list) else [doc]:
            out.append({"service": d.get("Service"), "state": d.get("State"), "health": d.get("Health") or ""})
    return out

