"""The workspaces on this computer (brief X1, D11): the list the workspace menu offers.

It lives outside every workspace, in ~/.datautonomic/workspaces.json ($DATAUTONOMIC_HOME
moves it; the tests do), because it must outlive any one of them and be found by the
switcher while no service runs. `pa init` adds the new workspace; `pa up` adds the one it
starts (so a workspace made before the list existed joins it the first time it runs);
`pa workspaces list | add | remove` show and change it. `remove` (pipeline_agent/remove.py) also
removes the workspace's Docker containers and volumes, and with --delete-files its folder and data
root; `remove()` here only takes an entry off the list.

Only one workspace runs at a time on this computer (8 GB); its state is read from its own
service record, never by asking a network address.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path

HOME_ENV = "DATAUTONOMIC_HOME"


def home() -> Path:
    return Path(os.environ.get(HOME_ENV) or "~/.datautonomic").expanduser()


def list_file() -> Path:
    return home() / "workspaces.json"


def key_of(root) -> str:
    """A short, stable name for a workspace in a link or a form (its folder is not put in pages)."""
    return hashlib.sha1(str(Path(root).expanduser().resolve()).encode()).hexdigest()[:10]


def load() -> list[dict]:
    """[{"root", "name", "added_at"}], oldest first. A damaged file reads as empty."""
    try:
        doc = json.loads(list_file().read_text())
        return [x for x in doc.get("workspaces", []) if isinstance(x, dict) and x.get("root")]
    except (OSError, ValueError, AttributeError):
        return []


def _save(items: list[dict]) -> None:
    f = list_file()
    f.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=f.parent, prefix=".workspaces.")
    with os.fdopen(fd, "w") as out:
        json.dump({"workspaces": items}, out, indent=2)
    os.replace(tmp, f)
    _CACHE.clear()


def add(root, name: str = "") -> dict:
    """Put a workspace on the list (again: its name is brought up to date). Returns its entry."""
    root = str(Path(root).expanduser().resolve())
    items = load()
    for x in items:
        if x["root"] == root:
            if name and x.get("name") != name:
                x["name"] = name
                _save(items)
            return x
    entry = {"root": root, "name": name or Path(root).name, "added_at": dt.datetime.now().isoformat(timespec="seconds")}
    _save(items + [entry])
    return entry


def remove(root_or_key: str) -> bool:
    items = load()
    keep = [x for x in items if x["root"] != str(Path(root_or_key).expanduser().resolve()) and key_of(x["root"]) != root_or_key]
    if len(keep) == len(items):
        return False
    _save(keep)
    return True


def find(key: str) -> dict | None:
    return next((x for x in load() if key_of(x["root"]) == key), None)


_CACHE: dict = {}


def describe(entry: dict) -> dict:
    """{"key", "root", "name", "sub", "state", "running"}: what the menu shows of one workspace.
    Read from its folder (a few small files), kept ten seconds."""
    root = entry["root"]
    hit = _CACHE.get(root)
    if hit and time.monotonic() - hit[0] < 10:
        return hit[1]
    out = {"key": key_of(root), "root": root, "name": entry.get("name") or Path(root).name, "sub": "", "state": "Stopped",
           "running": False, "unfinished": False}
    try:
        from . import workspace as W
        from .service import service_state
        ws = W.load(root)
        from .dashboard.ui import words as WD
        out["name"] = WD.name(ws.name)                                 # as the menu names the current one
        label = ws.storage.label.lower()
        where = "BigQuery" if label.startswith("bigquery") else "On this computer"
        n = len(list(ws.contracts.glob("*.yaml")))
        from .setup.flow import unfinished
        out["unfinished"] = unfinished(ws)
        out["sub"] = where if out["unfinished"] else f"{where} · {n} table{'s' if n != 1 else ''}"
        if service_state(ws):
            out["state"], out["running"] = "Running", True
        elif out["unfinished"]:
            out["state"] = "Setup not finished"
    except (Exception, SystemExit):                                    # noqa: BLE001 (WorkspaceError is a SystemExit)
        out["sub"], out["state"] = "folder not found or not a workspace", "Missing"
    _CACHE[root] = (time.monotonic(), out)
    return out


def listed(current_root=None) -> list[dict]:
    """Every workspace on the list, described; the one serving this page marked "current"."""
    cur = str(Path(current_root).resolve()) if current_root else ""
    out = []
    for x in load():
        d = dict(describe(x))
        d["current"] = d["root"] == cur
        out.append(d)
    return out
