"""What the system itself put into the workspace's contracts and pipelines, and when: one line per file.

An agent session is proven to have stayed in its staging area by hashing the live files before and
after it. An approval, a generated pipeline or a name saved while the agent worked changes live files
too, and rightly: without this record that was called an integrity violation of the agent, and a correct
repair of another table was refused (found on Hand test, brief X6).
"""
from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path

FILE = "installs.jsonl"


def _path(root) -> Path:
    return Path(root) / "state" / FILE


def _sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def note(root, paths) -> None:
    """The system has just written these files or folders (relative to the workspace, or absolute)."""
    root = Path(root).resolve()
    if not (root / "state").is_dir():
        return
    lines = []
    for rel in paths:
        p = Path(rel) if Path(rel).is_absolute() else root / rel
        for f in sorted(p.rglob("*")) if p.is_dir() else [p]:
            if f.is_file() and "__pycache__" not in f.parts:
                lines.append(json.dumps({"at": time.time(), "file": str(f.resolve().relative_to(root)), "sha256": _sha(f)}))
    if lines:
        with open(_path(root), "a") as out:
            out.write("\n".join(lines) + "\n")


def ours(root, paths, since: float) -> set:
    """Which of these (absolute) files hold exactly what the system itself wrote since then."""
    if root is None:
        return set()
    root, last = Path(root).resolve(), {}
    try:
        text = _path(root).read_text()
    except OSError:
        return set()
    for ln in text.splitlines():
        try:
            r = json.loads(ln)
            if r["at"] >= since:
                last[r["file"]] = r["sha256"]
        except (ValueError, KeyError, TypeError):
            continue
    out = set()
    for p in paths:
        try:
            if last.get(str(Path(p).resolve().relative_to(root))) == _sha(Path(p)):
                out.add(p)
        except (OSError, ValueError):
            continue
    return out
