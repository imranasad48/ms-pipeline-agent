"""Is everything as it was when a change was tested? (brief AC2, stage 3)

Approving a change used to load every table it touches once more from all the files before it was installed: minutes in
which the page said nothing. The test before the proposal was shown is that very load. So the state it was made with is
kept (the files of the change, the contracts in use, the delivered files, the day, the limits), and when all of it is
still the same at the approval, the test stands and its tables are the ones live is held against. If anything differs, the
load is made again, as before."""
from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path

import yaml

from .case import fingerprint

KEPT = "tested_with.json"


def _settles(settings) -> float:
    """After how many seconds without a change a delivered file counts as complete (the longest anybody asked for)."""
    from ..readiness import DEFAULT_SETTLE_S
    got = [DEFAULT_SETTLE_S]
    if getattr(settings, "workspace_root", None):
        from .. import workspace as W
        got.append(float(W.load(settings.workspace_root).detection.get("settle_seconds") or 0))
    for p in Path(settings.contracts_dir or settings.live_path("contracts/x.yaml").parent).rglob("*.yaml"):
        for s in (yaml.safe_load(p.read_text()) or {}).get("sources") or []:
            got.append(float((s.get("ready") or {}).get("settle_seconds") or 0) if isinstance(s, dict) else 0)
    return max(got)


def _files(root: Path, restricted=(), settles: float = 0) -> list:
    """Every delivered file with its size, its time, and whether it was complete by now: a load leaves out one that is
    still arriving, and nothing about the file itself says so afterwards."""
    from ..workspace import is_restricted
    out, now = [], time.time()
    for d, names, files in os.walk(root):
        names.sort()
        for f in sorted(files):
            p = Path(d) / f
            if is_restricted(f, restricted) or "__pycache__" in p.parts:
                continue
            st = p.stat()
            out.append([p.relative_to(root).as_posix(), st.st_size, st.st_mtime_ns, now - st.st_mtime >= settles])
    return out


def around(settings) -> str:
    """The contracts in use and the delivered files, as one short text."""
    c = Path(settings.contracts_dir or settings.live_path("contracts/x.yaml").parent)
    if not getattr(settings, "data_root", None):
        raise ValueError("no folder of delivered files is known")
    doc = [[[p.relative_to(c).as_posix(), fingerprint(p)] for p in sorted(c.rglob("*.yaml"))], _files(Path(settings.data_root), settings.restricted_files, _settles(settings))]
    return hashlib.sha256(json.dumps(doc).encode()).hexdigest()


def refused_with(settings) -> str:
    """The same for the record of a refusal ("" when it cannot be said: then nothing is held back for it later)."""
    try:
        return around(settings)
    except Exception:                                          # noqa: BLE001  (never in the way of the refusal itself)
        return ""


def state(settings, root: Path, pid: str) -> str:
    """What the test of one pipeline of a change depends on, as one short text."""
    staged = [p for p in sorted((root / "staging" / "contracts").rglob("*.yaml")) + sorted((root / "staging" / "pipelines" / pid).rglob("*"))
              if p.is_file() and "__pycache__" not in p.parts]
    day = ""
    if getattr(settings, "workspace_root", None):
        from .. import clock as CK
        day = CK.load(settings.workspace_root).now().date().isoformat()
    doc = {"staged": [[p.relative_to(root / "staging").as_posix(), fingerprint(p)] for p in staged],
           "around": around(settings), "day": day}
    return hashlib.sha256(json.dumps(doc).encode()).hexdigest()


def began(settings, case) -> dict:
    """{pipeline: the state its test begins with} ({} when it cannot be said: then the approval loads again)."""
    try:
        return {pid: state(settings, case.root, pid) for pid in [case.pipeline_id, *case.others]}
    except Exception as ex:                                    # noqa: BLE001
        print(f"[test area] what the test is made with is not kept: {type(ex).__name__}: {str(ex)[:200]}")
        return {}


def keep(settings, case, was: dict) -> None:
    """After the test: {pipeline: the state, and where its table was built}, of those whose state is still the one the
    test began with (a file that came while it ran is in no test)."""
    from .checks import trial
    now = began(settings, case)
    doc = {}
    for pid, s in was.items():
        if now.get(pid) == s:
            one = case if pid == case.pipeline_id else case.of(pid)
            doc[pid] = {"state": s, "scope": str(trial(settings, one.work, "preview" if one is case else f"preview_{pid}"))}
    (case.root / KEPT).write_text(json.dumps(doc, indent=1))


def still(settings, root: Path, pid: str) -> str:
    """The address of the table the test built, when everything is as it was ("" when it is not, or is not known)."""
    from ..runtime.storage import open_storage
    try:
        rec = json.loads((root / KEPT).read_text())[pid]
        if rec["state"] != state(settings, root, pid) or not open_storage(rec["scope"]).tables():
            return ""
        return rec["scope"]
    except Exception:                                          # noqa: BLE001  (not known is not the same)
        return ""
