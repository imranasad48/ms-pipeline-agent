"""Removing a workspace from this computer (brief X4, stage 6): `pa workspaces remove <name>`.

What it removes:
  - its entry in the workspace menu (the switcher's list, ~/.datautonomic/workspaces.json);
  - the Docker containers and volumes of its own Compose project (pa-<name>), and nothing else;
  - only with --delete-files: the workspace folder and its data root.

What it leaves, and says how to remove by hand: the BigQuery datasets of a workspace that keeps its
tables there, and the Keychain entries (the email password, the BigQuery key).

It refuses a workspace whose service or Airflow is running, and a data root another workspace on
the list also reads. It asks the person to type the workspace's name before it removes anything.
The real workspace, supply_chain, is refused unless a second, separate flag is given.
"""
from __future__ import annotations

import json
import shlex
import shutil
import subprocess
from pathlib import Path

PROTECTED = ("supply_chain",)
PROTECTED_FLAG = "--yes-even-supply-chain"


class RemoveRefused(Exception):
    pass


def _docker(args: list, timeout: float = 120) -> tuple[int, str]:
    exe = shutil.which("docker")
    if not exe:
        return 127, "docker is not installed"
    try:
        p = subprocess.run([exe, *args], capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as ex:
        return 1, f"{type(ex).__name__}: {ex}"
    return p.returncode, (p.stdout or "") + (p.stderr or "")


def docker_parts(project: str) -> dict:
    """{"containers": [(name, state)], "volumes": [names], "networks": [names], "error": why Docker could not be asked}."""
    code, out = _docker(["ps", "-a", "--filter", f"label=com.docker.compose.project={project}",
                         "--format", "{{.Names}}\t{{.State}}"])
    if code != 0:
        return {"containers": [], "volumes": [], "networks": [], "error": out.strip()[:300] or f"docker exited {code}"}
    containers = [tuple((ln.split("\t") + [""])[:2]) for ln in out.splitlines() if ln.strip()]
    code, out = _docker(["volume", "ls", "--filter", f"label=com.docker.compose.project={project}",
                         "--format", "{{.Name}}"])
    volumes = [ln.strip() for ln in out.splitlines() if ln.strip()] if code == 0 else []
    net, said = _docker(["network", "ls", "--filter", f"label=com.docker.compose.project={project}", "--format", "{{.Name}}"])
    networks = [ln.strip() for ln in said.splitlines() if ln.strip()] if net == 0 else []
    return {"containers": containers, "volumes": volumes, "networks": networks, "error": "" if code == 0 else out.strip()[:300]}


def find(name: str) -> dict:
    """The entry on the list whose workspace name, menu name, folder or key is ``name``."""
    from . import workspaces as WL
    from .dashboard.ui import words as WD
    want = str(name).strip()
    hits = []
    for x in WL.load():
        root = x["root"]
        names = {x.get("name") or "", Path(root).name, WL.key_of(root), root}
        try:
            from . import workspace as W
            ws = W.load(root)
            names |= {ws.name, WD.name(ws.name)}
        except (Exception, SystemExit):                       # noqa: BLE001  (a folder that is gone)
            pass
        if want in names or want.lower() in {n.lower() for n in names if n}:
            hits.append(x)
    if not hits:
        raise RemoveRefused(f"no workspace on the list is called {want!r} (pa workspaces list shows them)")
    if len(hits) > 1:
        raise RemoveRefused(f"{len(hits)} workspaces on the list answer to {want!r}: name its folder instead")
    return hits[0]


def plan(name: str, delete_files: bool = False, protected_ok: bool = False, running_ok: bool = False) -> dict:
    """What removing the workspace ``name`` would do; RemoveRefused says why it may not. ``running_ok``: only
    asked what it would do (it is stopped before it is carried out)."""
    from . import workspaces as WL
    from .airflow.compose import project_name
    from .service import service_state
    from .dashboard.ui import words as WD
    entry = find(name)
    root = Path(entry["root"])
    try:
        from . import workspace as W
        ws = W.load(root)
    except (Exception, SystemExit) as ex:                      # noqa: BLE001
        ws = None
        why = str(ex)
    if ws is None:
        return {"name": entry.get("name") or root.name, "called": WD.name(entry.get("name") or root.name), "root": str(root), "missing": why, "project": "",
                "containers": [], "volumes": [], "networks": [], "files": [], "left": [], "data_root": ""}
    if ws.name in PROTECTED and not protected_ok:
        raise RemoveRefused(f"{ws.name} is the real workspace and is never removed by this command "
                            f"(a second flag, {PROTECTED_FLAG}, would be needed)")
    if not running_ok and service_state(ws):
        raise RemoveRefused(f"{ws.name} is running: stop it first (pa down), then remove it")
    project = project_name(ws)
    parts = docker_parts(project)
    running = [n for n, st in parts["containers"] if st in ("running", "restarting", "paused")]
    if running and not running_ok:
        raise RemoveRefused(f"{ws.name}'s Airflow is running ({', '.join(running)}): stop it first (pa down)")
    data_root = Path(ws.data_root).resolve()
    files = []
    if delete_files:
        others = []
        for x in WL.load():
            if x["root"] == entry["root"]:
                continue
            try:
                o = W.load(x["root"])
                if Path(o.data_root).resolve() == data_root:
                    others.append(o.name)
            except (Exception, SystemExit):                    # noqa: BLE001
                continue
        if others:
            raise RemoveRefused(f"its data root {data_root} is also read by {', '.join(others)}: nothing is removed")
        files = [str(root.resolve())] + ([str(data_root)] if data_root.exists() and not _inside(data_root, root) else [])
    left = []
    label = ws.storage.label.lower()
    if label.startswith("bigquery"):
        bq = (ws.cfg.get("storage") or {}).get("bigquery") or {}
        proj = bq.get("project") or "?"
        sets = sorted({v for k, v in bq.items() if k.endswith("_dataset") and v})
        left.append(("BigQuery datasets", f"{', '.join(sets) or 'its datasets'} in project {proj}",
                     f"bq rm -r -f --dataset {proj}:<dataset> (or the Google Cloud console)"))
        left.append(("Keychain entry (BigQuery key)", f"service pipeline-agent-bigquery, account {proj}",
                     f"security delete-generic-password -s pipeline-agent-bigquery -a {shlex.quote(proj)}  (only if no other "
                     "workspace uses that project)"))
    left.append(("Keychain entry (email password)", f"service pipeline-agent, account {ws.name}:smtp, if one was set",
                 f"security delete-generic-password -s pipeline-agent -a {shlex.quote(ws.name + ':smtp')}"))   # pasted as it is
    if not delete_files:
        left.append(("Files", f"the folder {root} and the data root {data_root}", "pa workspaces remove … --delete-files"))
    return {"name": ws.name, "called": WD.name(ws.name), "root": str(root), "project": project, "containers": [n for n, _ in parts["containers"]],
            "volumes": parts["volumes"], "networks": parts.get("networks") or [], "docker_error": parts["error"], "files": files, "left": left,
            "data_root": str(data_root), "missing": ""}


# what a workspace's folder holds (workspace.init and what the system writes there): nothing else is removed
OWN = ("workspace.yaml", "thresholds.yaml", ".gitignore", ".git", ".DS_Store", "airflow", "assistant", "business", "clock.yaml",
       "contracts", "dashboards", "dbt", "grafana", "history", "learned", "logs", "pipelines", "policy", "proposals", "setup",
       "state", "warehouse", "detection.yaml", "evaluation")


def discard_plan(root, running_ok: bool = False) -> dict:
    """What discarding an unfinished setup removes (brief X7): the workspace whole, with its Docker parts and
    its place in the menu, and never the data folder, wherever that is. RemoveRefused: why it may not."""
    from . import workspace as W
    from .setup.flow import unfinished
    ws = W.load(root)
    if not unfinished(ws):
        raise RemoveRefused(f"{ws.name} has tables: only a setup that is not finished can be discarded")
    p = plan(str(Path(root).resolve()), running_ok=running_ok)
    here, data = Path(ws.root).resolve(), Path(ws.data_root).resolve()
    if here == data or _inside(here, data) and here.name in OWN:
        raise RemoveRefused("its folder is its data folder")
    def bare(d: Path) -> bool:
        return _inside(d, here) and d.is_dir() and not d.is_symlink() and not any(x.is_file() for x in d.rglob("*") if x.name != ".DS_Store")
    empty = bare(data)
    p["parts"] = [str(here / n) for n in OWN if (here / n).exists() and not (_inside(data, here / n) and not empty)]
    # the folder "Add workspace" made for data that never came, or that the person then kept elsewhere
    p["parts"] += [str(d) for d in dict.fromkeys((data, here / "data")) if d != here and bare(d)]
    p["folder"] = str(here)
    p["left"] = [x for x in p["left"] if x[0].startswith("BigQuery")]
    return p


def discard(root, log=print) -> dict:
    """Carry it out: {"removed", "failed", "left": what of the folder is not the system's and stays}."""
    p = discard_plan(root)
    here = Path(p["folder"])
    failed = []
    for f in p["parts"]:
        f = Path(f)
        try:
            shutil.rmtree(f) if f.is_dir() and not f.is_symlink() else f.unlink()
        except FileNotFoundError:
            continue
        except OSError as ex:
            failed.append(("file", f.name, str(ex)[:200]))
    left = sorted(x.name for x in here.iterdir()) if here.is_dir() else []
    if not left and here.is_dir():
        here.rmdir()
    out = carry_out({**p, "files": []}, log)
    return {"removed": out["removed"], "failed": failed + out["failed"], "left": left}


def _inside(p: Path, folder: Path) -> bool:
    try:
        p.resolve().relative_to(folder.resolve())
        return True
    except ValueError:
        return False


def describe(p: dict) -> str:
    lines = [f"Removing the workspace {p['name']} ({p['root']}):", "", "It removes:",
             "  - its entry in the workspace menu (pa workspaces list)"]
    if p.get("project"):
        lines.append(f"  - the Docker containers of Compose project {p['project']}: "
                     + (", ".join(p["containers"]) or "none exist"))
        lines.append(f"  - the Docker volumes of that project: " + (", ".join(p["volumes"]) or "none exist"))
        lines.append(f"  - the Docker network of that project: " + (", ".join(p.get("networks") or []) or "none exists"))
        if p.get("docker_error"):
            lines.append(f"    (Docker could not be asked: {p['docker_error']}; nothing of Docker is removed)")
    for f in p["files"]:
        lines.append(f"  - the folder {f} and everything in it")
    if p.get("missing"):
        lines.append(f"  (its folder cannot be read: {p['missing']})")
    lines += ["", "It leaves:"]
    for what, which, how in p["left"]:
        lines.append(f"  - {what}: {which}")
        lines.append(f"      to remove by hand: {how}")
    if not p["left"]:
        lines.append("  - nothing")
    return "\n".join(lines)


def carry_out(p: dict, log=print) -> dict:
    """Remove what the plan names, in this order: Docker (containers, volumes, the network), the files,
    the menu entry. Returns what was removed and what could not be."""
    from . import workspaces as WL
    done, failed = [], []
    if p["containers"]:
        code, out = _docker(["rm", "-f", *p["containers"]])
        (done if code == 0 else failed).append(("containers", ", ".join(p["containers"]), out.strip()[:200]))
    if p["volumes"]:
        code, out = _docker(["volume", "rm", *p["volumes"]])
        (done if code == 0 else failed).append(("volumes", ", ".join(p["volumes"]), out.strip()[:200]))
    if p.get("networks"):
        code, out = _docker(["network", "rm", *p["networks"]])
        (done if code == 0 else failed).append(("network", ", ".join(p["networks"]), out.strip()[:200]))
    for f in p["files"]:
        try:
            shutil.rmtree(f)
            done.append(("folder", f, ""))
        except OSError as ex:
            failed.append(("folder", f, str(ex)[:200]))
    if WL.remove(p["root"]):
        done.append(("menu entry", p["name"], ""))
    for kind, what, _ in done:
        log(f"removed {kind}: {what}")
    for kind, what, why in failed:
        log(f"NOT removed {kind}: {what} ({why})")
    return {"removed": done, "failed": failed}


def record(p: dict, out: dict) -> str:
    return json.dumps({"workspace": p["name"], "root": p["root"], "removed": out["removed"],
                       "failed": out["failed"]}, default=str)
