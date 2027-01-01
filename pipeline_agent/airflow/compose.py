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
    <ws>/workspace.yaml, thresholds.yaml, contracts/, learned/, policy/ -> /opt/pa/workspace/... (ro)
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
        "WS_POLICY": str(ws.policy_dir),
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
    for d in (ws.pipelines, ws.contracts, ws.learned, ws.policy_dir, ws.state, ws.runtime_scratch, ws.internal_dir,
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


def database_state(ws) -> str:
    """"ready", "empty" (no tables of Airflow's, or no user: its one-time setup never ran to the end on it) or
    "unknown" (it cannot be asked). Asked of the database itself: a workspace that was moved or restored brings its
    folder and the mark in it, not the database, which is a Docker volume of this computer."""
    ask = ("SELECT CASE WHEN to_regclass('public.alembic_version') IS NULL OR to_regclass('public.ab_user') IS NULL "
           "THEN 'empty' ELSE 'tables' END", "SELECT CASE WHEN count(*) = 0 THEN 'empty' ELSE 'ready' END FROM ab_user")
    said = ""
    try:
        if run(ws, "up", "-d", "--wait", "--wait-timeout", "120", "postgres", timeout=900).returncode != 0:
            return "unknown"
        for q in ask:
            p = run(ws, "exec", "-T", "postgres", "psql", "-U", "airflow", "-d", "airflow", "-tAc", q, timeout=60)
            said = (p.stdout or "").strip() if p.returncode == 0 else ""
            if said != "tables":
                break
    except (OSError, subprocess.TimeoutExpired):
        return "unknown"
    return said if said in ("empty", "ready") else "unknown"


def to_enable(ws) -> Path:
    """The pipelines to switch on again after the scheduler's database was set up anew: kept as a file until it is
    done, so that a start that was interrupted goes on with it."""
    return ws.airflow_dir / ".enable-again.json"


def were_enabled(ws) -> list:
    """The pipelines that were switched on when the service last saw the scheduler (its own record in the workspace)."""
    try:
        dags = json.loads(ws.airflow_snapshot.read_text()).get("dags") or {}
    except (OSError, ValueError, AttributeError):
        return []
    return sorted(d for d, i in dags.items() if isinstance(i, dict) and i.get("paused") is False
                  and (ws.pipelines / d).is_dir())


def enable_again(ws, log=print, wait_s: float = 300) -> dict:
    """{pipeline: "" or why not}: every pipeline that was on is switched on again in a scheduler set up anew."""
    try:
        want = json.loads(to_enable(ws).read_text())
    except (OSError, ValueError):
        return {}
    from ..dashboard import airflow as afl
    af, end, out = afl.AirflowCLI.for_workspace(ws), time.monotonic() + wait_s, {p: "the scheduler does not list it yet" for p in want}
    while any(out.values()):
        for pid in [p for p, why in out.items() if why]:
            try:
                info = af.dag_info(pid)
                if info is not None:
                    if info.get("paused"):
                        af.unpause(pid)
                    out[pid] = ""
            except afl.AirflowError as ex:
                out[pid] = str(ex)[:200]
        if not any(out.values()) or time.monotonic() > end:
            break
        time.sleep(3)
    left = sorted(p for p, why in out.items() if why)
    if left:
        to_enable(ws).write_text(json.dumps(left))         # the next `pa up` goes on with these
    else:
        to_enable(ws).unlink(missing_ok=True)
    return out


# ------------------------------------------------------------------ what is down, and bringing it back
PART_NAMES = {"postgres": "the scheduler's database (Postgres)", "airflow-webserver": "the scheduler's web server",
              "airflow-scheduler": "the scheduler (Airflow)", "grafana": "the dashboards' server (Grafana)"}
BROKEN = ("restarting", "dead", "paused", "removing")       # starting such a container again is not enough


def looks(ws) -> dict:
    """{service: {"state", "health", "id", "trouble"}} for every container of the stack; ``trouble`` is ""
    for one that runs and is not unhealthy, else what is wrong, in words."""
    have = {c["service"]: c for c in ps(ws)}
    out = {}
    for s in services(ws):
        c = have.get(s) or {}
        state, h = c.get("state") or "", c.get("health") or ""
        trouble = ("not created yet" if not state else "stopped" if state in ("exited", "created") else
                   "starting over and over" if state == "restarting" else state if state != "running" else
                   "unhealthy" if h == "unhealthy" else "")
        out[s] = {"state": state, "health": h, "id": c.get("id") or "", "trouble": trouble}
    return out


def last_words(ws, service: str) -> str:
    """The last line a container wrote: the reason a person is given when it cannot be brought up."""
    try:
        p = run(ws, "logs", "--no-log-prefix", "--tail", "5", service, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    lines = [ln.strip() for ln in ((p.stdout or "") + "\n" + (p.stderr or "")).splitlines() if ln.strip()]
    return lines[-1][:300] if lines else ""


def _tail(p) -> str:
    lines = [ln for ln in (p.stderr or p.stdout or "").splitlines() if ln.strip()]
    if full := no_room("\n".join(lines)):
        return full
    return lines[-1].strip()[:300] if lines else f"docker compose exited {p.returncode}"


# a stopped container remembers its network by number: when that one was taken out of Docker (`docker network prune`, a clean-up by hand), it can
# never start again, and is made anew on the network there is now (brief AC2, stage 7: a workspace of ac-final that `pa up` could not bring back)
NO_NETWORK = r"network [0-9a-f]{12,} not found"


def repair(ws, log=print, wait_s: float = 300, before: dict | None = None) -> list:
    """Look at every container of the stack, start or repair what is down, and wait until each works:
    [{"part", "found", "did", "ok", "why"}]. A container that starts over and over, or is unhealthy, is
    made anew (its data is in its volume). The database comes first: the others need it. ``before``: what was
    found before anything was touched (``prepare`` starts the database to ask it something)."""
    before = before or looks(ws)
    failed = {}                                            # service -> what docker said

    def go(names: list, anew: bool = False, wait: bool = False) -> bool:
        args = ["up", "-d"] + (["--force-recreate", "--no-deps"] if anew else []) + (
            ["--wait", "--wait-timeout", "120"] if wait else [])
        try:
            p = run(ws, *args, *names, timeout=900)
        except subprocess.TimeoutExpired:
            failed.update({n: "docker compose did not finish within 15 minutes" for n in names})
            return False
        if p.returncode != 0:
            if not anew and re.search(NO_NETWORK, f"{p.stderr or ''}{p.stdout or ''}", re.I):
                return go(names, anew=True, wait=wait)
            failed.update({n: _tail(p) for n in names})
            return False
        for n in names:
            failed.pop(n, None)
        return True

    def broken(s: str, now: dict) -> bool:
        return now[s]["state"] in BROKEN or now[s]["trouble"] == "unhealthy"
    anew = [s for s in before if broken(s, before)]
    done = {}
    if go(["postgres"], anew="postgres" in anew, wait=True) or go(["postgres"], anew=True, wait=True):
        rest = [s for s in anew if s != "postgres"]
        if rest:
            go(rest, anew=True)
        go(services(ws))
    touched = any(before[s]["trouble"] for s in before)
    airflow = ["airflow-webserver", "airflow-scheduler"]
    if not failed and not wait_healthy(ws, timeout=wait_s if touched else 60, log=log):
        log("airflow: it does not report healthy; its two containers are made anew once ...")
        done.update({s: "made it anew" for s in airflow})
        go(airflow, anew=True)
        wait_healthy(ws, timeout=wait_s, log=log)
    works = healthy(ws)
    if not failed and "grafana" in before:
        end = time.monotonic() + (240 if before["grafana"]["trouble"] else 60)
        while time.monotonic() < end and not GF.state(ws)["up"]:
            time.sleep(3)
    end = time.monotonic() + 60                            # a health check that has not had its first turn yet
    now = looks(ws)
    while time.monotonic() < end and any(c["health"] == "starting" for c in now.values()):
        time.sleep(3)
        now = looks(ws)
    out = []
    for s, was in before.items():
        c = now[s]
        said = failed.get(s) if c["trouble"] else ""       # docker's own words, for what is still down
        why = said or c["trouble"]
        if not why and s in airflow and not works:
            h = health(ws)
            part = {"airflow-webserver": "metadatabase", "airflow-scheduler": "scheduler"}[s]
            if h is None:
                why = "Airflow does not answer" if s == "airflow-webserver" else ""
            elif (h.get(part) or {}).get("status") != "healthy":
                why = f"Airflow reports its {part} is not healthy"
        if not why and s == "grafana" and not GF.state(ws)["up"]:
            why = "it runs but does not answer"
        if why and not said:
            line = last_words(ws, s)
            why += f" (its last line: {line})" if line else ""
        did = done.get(s) or ("" if was["id"] == c["id"] and not was["trouble"] else
                              "started it" if was["trouble"] in ("stopped", "not created yet") else
                              "made it anew" if was["trouble"] else "made it anew: its settings had changed")
        out.append({"part": s, "found": was["trouble"] or "running", "did": did, "ok": not why, "why": why})
    return out


def prepare(ws, log=print) -> str:
    """Everything before the containers: the files, the image, the metadata database of a first start.
    "" or why it could not be done."""
    f = write(ws)
    log(f"airflow: compose file {f} (project {project_name(ws)})")
    if not ensure_image(ws, log):
        return "the scheduler's image could not be built"
    known = initialised_marker(ws).exists()
    found = database_state(ws)
    if found == "empty" or not known:
        if known:
            log("airflow: the scheduler's database is empty (this workspace was moved, restored, or its Docker volumes "
                "were removed): it is set up again; the runs the scheduler listed before are not in it")
        else:
            log("airflow: first start: migrating the metadata database and creating the admin user ...")
        again = were_enabled(ws)
        if again and found == "empty" and not to_enable(ws).exists():
            to_enable(ws).write_text(json.dumps(again))
        p = run(ws, "run", "--rm", "airflow-init", timeout=900)
        if p.returncode != 0:
            log(no_room(p.stderr or p.stdout) or "airflow: init failed:\n" + "\n".join((p.stderr or p.stdout).splitlines()[-15:]))
            return "the scheduler's database could not be set up: " + _tail(p)
        initialised_marker(ws).write_text(time.strftime("%Y-%m-%dT%H:%M:%S%z") + "\n")
    return ""


def up(ws, log=print) -> bool:
    """Generate the files, init the metadata DB once, start what is down, wait until healthy."""
    if not ensure_docker(log):
        write(ws)
        return False
    write(ws)
    before = looks(ws)
    if prepare(ws, log):
        return False
    parts = repair(ws, log, before=before)
    for p in parts:
        if not p["ok"]:
            log(f"airflow: {PART_NAMES[p['part']]} is not working: {p['why']}")
    if not all(p["ok"] for p in parts if p["part"] != "grafana"):
        log(f"airflow: not healthy after waiting; see `docker compose -f {compose_file(ws)} logs`")
        return False
    log(f"airflow: healthy  http://localhost:{int(ws.airflow.get('webserver_port', 8080))}"
        f"  (login {ws.airflow.get('admin_user', 'admin')}/{ws.airflow.get('admin_password', 'admin')})")
    for pid, why in enable_again(ws, log).items():
        log(f"airflow: {pid} " + (f"could not be switched on again: {why}" if why else "is switched on again, as it was"))
    if ws.grafana.get("enabled", True):
        g = GF.state(ws)
        log(f"grafana: {'up' if g['up'] else 'NOT answering yet'}  {g['url']}  (no sign-in: anyone on this computer "
            f"can open it)  {_count(g['dashboards'], 'dashboard')}")
    return True


NO_ROOM = r"address pools have been fully subnetted|non-overlapping IPv4 address pool"


def no_room(text: str) -> str:
    """Docker's "no address is left for another network", in words, with who holds one and what to do ("" when the text says
    something else)."""
    if not re.search(NO_ROOM, str(text), re.I):
        return ""
    idle = idle_networks()
    return ("Docker has no room for one more network. Each workspace that was started keeps one until it is put down"
            + (f", and {_count(len(idle), 'workspace')} that {'does' if len(idle) == 1 else 'do'} not run still "
               f"{'holds' if len(idle) == 1 else 'hold'} one: {', '.join(idle[:8])}{' and more' if len(idle) > 8 else ''}" if idle else "")
            + ". Run `pa down` for one or more you do not use (their data stays), then try again.")


def idle_networks() -> list:
    """The workspaces (by name) that hold a network in Docker and run nothing."""
    def ask(*a) -> set:
        try:
            p = subprocess.run(["docker", *a, "--filter", "label=com.docker.compose.project", "--format",
                                '{{.Label "com.docker.compose.project"}}'], capture_output=True, text=True, timeout=30)
        except (OSError, subprocess.TimeoutExpired):
            return set()
        return {x.strip()[3:] for x in p.stdout.splitlines() if x.strip().startswith("pa-")} if p.returncode == 0 else set()
    return sorted(ask("network", "ls") - ask("ps"))


def stop(ws, log=print) -> bool:
    """Stop the stack and take its containers and its network out of Docker; what they hold is in volumes, and stays
    (brief AC2, stage 1: Docker has room for about thirty networks, and every stopped workspace kept one)."""
    if not compose_file(ws).exists():
        log("airflow: no compose file in this workspace (never started)")
        return True
    if not docker_ready():
        log("airflow: docker is not running; nothing to stop")
        return True
    p = run(ws, "down", "--remove-orphans", timeout=300)
    log("airflow: stopped; its containers and its network are out of Docker, its data stays" if p.returncode == 0 else "airflow: stop failed: " + (p.stderr or "").strip()[-400:])
    return p.returncode == 0


def ps(ws) -> list:
    """[{Service, State, Health, ID}] of this workspace's containers ([] if none / docker down)."""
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
            out.append({"service": d.get("Service"), "state": d.get("State"), "health": d.get("Health") or "",
                        "id": d.get("ID") or ""})
    return out

