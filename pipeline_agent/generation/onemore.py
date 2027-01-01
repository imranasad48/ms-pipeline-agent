"""A table is proven on its first load AND on one more delivery added to it (brief AC, stage 4).

A first load works a table out from everything at once. The loads after it add new rows to a table that is
there, and take another way through the engine: a table can pass the first and never load again. So the newest
delivery is held back, the table is loaded from the rest, and the delivery is then added, as it will be in
use. The same two loads show a fault that only a table in use has ("the table as it is plus the new file"),
where one file in an empty table shows nothing.
"""
from __future__ import annotations

import os
import shutil
from pathlib import Path


def newest(contract, data_root, cfg: dict, restricted=()) -> list:
    """The files of the newest delivery of each source that delivers one after another ([] when no source has two:
    there is then nothing to add a delivery to)."""
    from ..contracts import periods as P
    from ..detection.manifest import load_manifest
    out = []
    for s in load_manifest(Path(contract), cfg).sources:
        if not s.dated or s.delivery != "incremental":
            continue
        by: dict = {}
        for rel, per in P.files(s, data_root, restricted):
            by.setdefault((per.day, per.iso_week, per.hour), []).append(rel)
        if len(by) >= 2:
            out += [r for r in list(by.values())[-1] if r not in out]
    return sorted(out)


def files_without(data_root, dest, leave_out: set, restricted=(), own: bool = False) -> Path:
    """A folder with every file of the data root but the named ones (links to the same content, never the files
    themselves; copies where the disk cannot link). A restricted file is not even linked. ``own``: always copies,
    for a folder somebody else may write in."""
    from ..workspace import is_restricted
    data_root, dest = Path(data_root), Path(dest)
    shutil.rmtree(dest, ignore_errors=True)
    dest.mkdir(parents=True)
    for p in sorted(data_root.rglob("*")):
        rel = p.relative_to(data_root)
        if not p.is_file() or rel.as_posix() in leave_out or is_restricted(rel, restricted):
            continue
        (dest / rel).parent.mkdir(parents=True, exist_ok=True)
        if own:
            shutil.copy2(p, dest / rel)
            continue
        try:
            os.link(p, dest / rel)
        except OSError:
            shutil.copy2(p, dest / rel)
    return dest


def passed(res: dict | None) -> bool:
    from ..dbt.unfit import is_unfit                         # such values stop no load: they are judged by themselves
    from ..assumed import told_keys
    got, told = (res or {}).get("results") or {}, told_keys((res or {}).get("checks"))
    return bool(got) and all(v == "pass" for k, v in got.items()
                             if k.startswith(("step:", "validate:")) and not is_unfit(k.removeprefix("validate:")) and k not in told)


def why(res: dict | None) -> str:
    """What stopped a load, as it said it."""
    from ..assumed import told_keys
    errs = [f"{k.removeprefix('step:')}: {v}" for k, v in ((res or {}).get("errors") or {}).items()]
    bad = [f"check {c['check_id']}: {c.get('message') or 'failed'}" for c in (res or {}).get("checks") or [] if not c.get("passed") and f"validate:{c['check_id']}" not in told_keys([c])]
    return "; ".join([*errs, *bad])[:900] or "no reason was recorded"


def load_twice(files: Path, pid: str, data_root: Path, held: list, area, work: Path, run) -> dict:
    """The pipeline in ``files`` loaded into ``area`` from all files but ``held``, and then again with them, on top
    of what the first load left. {"held", "first", "more"} (``more`` None: the first load did not pass, so there
    is no table to add to). ``run(files, pid, root, area, sub, keep)``: one load; ``keep`` leaves the area as it is."""
    root = files_without(data_root, Path(work) / "without_the_newest", set(held), getattr(run, "restricted", ()))
    try:
        first = run(files, pid, root, area, "first", False)
        more = run(files, pid, data_root, area, "more", True) if passed(first) else None
    finally:
        shutil.rmtree(root, ignore_errors=True)
    return {"held": list(held), "first": first, "more": more}
