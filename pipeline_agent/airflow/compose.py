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
C_WS = "/opt/pa/workspace"
C_DATA = "/opt/pa/data"
C_WAREHOUSE_DIR = "/opt/pa/warehouse"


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
        "IMAGE": af.get("image", "apache/airflow:2.10.4"),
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
    }
    text = TEMPLATE.read_text()
    for k, v in subs.items():
        text = text.replace("@@" + k + "@@", json.dumps(v) if k not in ("PROJECT", "PORT") else v)
    yaml.safe_load(text)                      # fail here, not in docker, if the result is not YAML
    return text


def write(ws) -> Path:
    """(Re)generate the compose file. Creates the host folders the mounts need."""
    for d in (ws.pipelines, ws.contracts, ws.learned, ws.state, ws.runtime_scratch, ws.internal_dir,
              ws.warehouse_dir, ws.logs / "airflow", ws.airflow_dir):
        d.mkdir(parents=True, exist_ok=True)
    if not ws.thresholds.exists():
        ws.thresholds.write_text("{}\n")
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
    if not initialised_marker(ws).exists():
        log("airflow: first start: migrating the metadata database and creating the admin user ...")
        p = run(ws, "run", "--rm", "airflow-init", timeout=900)
        if p.returncode != 0:
            log("airflow: init failed:\n" + "\n".join((p.stderr or p.stdout).splitlines()[-15:]))
            return False
        initialised_marker(ws).write_text(time.strftime("%Y-%m-%dT%H:%M:%S%z") + "\n")
    p = run(ws, "up", "-d", "postgres", "airflow-webserver", "airflow-scheduler", timeout=900)
    if p.returncode != 0:
        log("airflow: docker compose up failed:\n" + "\n".join((p.stderr or p.stdout).splitlines()[-15:]))
        return False
    if not wait_healthy(ws, log=log):
        log(f"airflow: not healthy after waiting; see `docker compose -f {f} logs`")
        return False
    log(f"airflow: healthy  http://localhost:{int(ws.airflow.get('webserver_port', 8080))}"
        f"  (login {ws.airflow.get('admin_user', 'admin')}/{ws.airflow.get('admin_password', 'admin')})")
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

