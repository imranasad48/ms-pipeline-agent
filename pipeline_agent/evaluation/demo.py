"""Demonstrations on a running workspace: put one evaluated case into its data root, take it out
again (`pa evaluation demo list | inject <type> | restore`).

The case per failure type is the one the healing evaluation used (the newest results folder with a
`cases.json` and a `table.csv`, evaluated on the kind of pipeline the workspace runs: its
`evaluated.json`; a folder without one was evaluated on Python pipelines), so what the demonstration
should show is known: the check that raised the incident and the way the incident ended.

  inject   takes the case's files from the built scenario and delivers them into the data root of
           the current workspace: written beside the destination and moved into place, carrying
           the arrival time the scenario gives them (in a replayed workspace lateness is judged by
           that time). A file the scenario does not have is removed. The originals are saved first,
           with a record of every file of the data root (size, time, digest).
  restore  puts every original back with its original times and proves the data root is, file for
           file, what it was before the injection.

  sweep    every type in turn through the running workspace, watched as a person watches it
           (sweep.py).

One injection at a time. Nothing here opens the answer key: the selection (`cases.json`) and the
results table are the only evaluation outputs read, and restricted names in the data root are
recorded by size and time only, never opened.
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import os
import shutil
from pathlib import Path

from . import settings as S
from .builder import scenario_dir

STATE = "demo"                     # <workspace>/state/demo/


# ------------------------------------------------------------------ what was evaluated
EVALUATED = "evaluated.json"       # in a results folder: the kinds of pipeline the evaluation ran on


def pipeline_kinds(contracts) -> list:
    """The kinds of pipeline a workspace runs (python, dbt), from its contracts."""
    import yaml
    return sorted({str((yaml.safe_load(c.read_text()) or {}).get("kind") or "python")
                   for c in Path(contracts).glob("*.yaml")})


def results_kinds(d: Path) -> list:
    """The kinds of pipeline a results folder was evaluated on (one made before this was recorded:
    the workspace's pipelines were all Python then)."""
    try:
        return list(json.loads((d / EVALUATED).read_text())["pipelines"])
    except (OSError, ValueError, KeyError, TypeError):
        return ["python"]


def latest_results(kinds=None) -> Path:
    """The newest healing results folder that holds both the selection and the table, evaluated on
    the kinds of pipeline the workspace runs (``kinds``) when there is one (brief T2: a dbt pipeline's
    outcome can differ from a Python one's for the same case); else the newest of all."""
    found = [d for d in S.require("RESULTS_DIR").iterdir()
             if (d / "cases.json").is_file() and (d / "table.csv").is_file()]
    if not found:
        raise SystemExit("demo: no healing results with cases.json and table.csv; run `pa evaluation healing` first")
    same = [d for d in found if kinds is not None and results_kinds(d) == list(kinds)]
    return max(same or found, key=lambda d: (d / "table.csv").stat().st_mtime)


def cases() -> tuple[dict, dict, Path]:
    """(case per type, results row per type, the results folder)."""
    try:
        kinds = pipeline_kinds(_ws().contracts)
    except Exception:                                          # noqa: BLE001  (no workspace: the newest)
        kinds = None
    d = latest_results(kinds)
    rows = {r["type"]: r for r in csv.DictReader(open(d / "table.csv", newline=""))}
    return json.loads((d / "cases.json").read_text()), rows, d


def _specs(ws) -> dict:
    from ..detection import config as C
    from ..detection.manifest import load_manifests, sources_by_id
    return sources_by_id(load_manifests(ws.contracts, C.load_config(workspace=ws)))


def case_files(ws, c: dict, mapping: dict, seed: int) -> tuple[Path, list]:
    """(the scenario's data folder, the data-root-relative files that make up the case)."""
    sdata = scenario_dir(c["type"], seed) / "data"
    glob = (mapping["types"].get(c["type"]) or {}).get("swap")
    tgt = c["target"]
    if glob:
        return sdata, sorted(str(p.relative_to(sdata)) for p in sdata.glob(glob))
    if "/" not in tgt:                              # a table: the file its source reads
        spec = _specs(ws).get(c["source_id"])
        if spec is None:
            raise SystemExit(f"demo: this workspace has no source {c['source_id']}")
        return sdata, [spec.path_pattern.split("}/", 1)[-1]]
    if "*" in tgt:
        return sdata, sorted(str(p.relative_to(sdata)) for p in sdata.glob(tgt))
    return sdata, [tgt]


# ------------------------------------------------------------------ the data root, file for file
def _sha(path: Path) -> str:
    h = hashlib.sha1()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def snapshot(ws) -> dict:
    """{relative path: [size, mtime_ns, digest]} of every file of the data root. A restricted
    file is never opened: its digest is None."""
    from ..workspace import is_restricted
    root = Path(ws.data_root)
    out = {}
    for p in sorted(root.rglob("*")):
        if not p.is_file() or p.is_symlink():
            continue
        st = p.stat()
        rel = str(p.relative_to(root))
        out[rel] = [st.st_size, st.st_mtime_ns, None if is_restricted(p.name, ws.restricted_files) else _sha(p)]
    return out


def differences(before: dict, after: dict) -> list:
    out = []
    for rel in sorted(set(before) | set(after)):
        a, b = before.get(rel), after.get(rel)
        if a == b:
            continue
        if a is None:
            out.append(f"{rel}: was not there")
        elif b is None:
            out.append(f"{rel}: is gone")
        else:
            what = [n for n, x, y in (("size", a[0], b[0]), ("time", a[1], b[1]), ("content", a[2], b[2])) if x != y]
            out.append(f"{rel}: {', '.join(what)} differ")
    return out


def _deliver(src: Path, dst: Path, times: tuple[int, int]) -> None:
    """Write beside the destination, then move into place: no reader ever sees half a file."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_name(f".{dst.name}.arriving")
    shutil.copyfile(src, tmp)
    os.utime(tmp, ns=times)
    os.replace(tmp, dst)


# ------------------------------------------------------------------ commands
def _ws():
    from .. import workspace as W
    return W.resolve()


def _state(ws) -> Path:
    return Path(ws.state) / STATE


def _active(ws) -> dict | None:
    f = _state(ws) / "active.json"
    return json.loads(f.read_text()) if f.is_file() else None


def _period(c: dict, row: dict) -> str:
    case = row.get("case") or ""
    return case.rsplit(", ", 1)[-1] if ", " in case else c.get("business_date", "")


def _pipeline(row: dict) -> str:
    return (row.get("case") or "").split(" <- ", 1)[0]


def list_cases() -> str:
    from .scorer import load_mapping
    cs, rows, d = cases()
    mapping = load_mapping()
    ws = _ws()
    act = _active(ws)
    out = [f"cases and outcomes of {d}", ""]
    w = max(len(t) for t in cs)
    out.append(f"{'type':<{w}}  {'source':<26} {'period':<11} {'file(s)':<42} {'raised by':<34} outcome to expect")
    for t, c in cs.items():
        row = rows.get(t, {})
        if not c.get("mode"):
            out.append(f"{t:<{w}}  (no case: not detected)")
            continue
        _, files = case_files(ws, c, mapping, S.DEFAULT_SEED)
        shown = files[0] if len(files) == 1 else f"{len(files)} files ({c['target']})"
        raised = row.get("detected_as", "")
        if c["mode"] == "synthetic":
            raised = "a person's report (no check fires)"
        out.append(f"{t:<{w}}  {c['source_id']:<26} {_period(c, row):<11} {shown:<42} {raised:<34} {row.get('outcome', '')}")
    out += ["", f"injected now: {act['type']} (since {act['at']}); `pa evaluation demo restore` takes it out" if act
            else "nothing is injected now"]
    return "\n".join(out)


def _clock_note(ws, c: dict, row: dict) -> list:
    """What the workspace clock has to say for the case to be judged at all."""
    from .. import clock as CK
    ck = CK.load(ws.root)
    now = ck.now()
    day = dt.date.fromisoformat(str(c["business_date"])[:10])
    spec = _specs(ws).get(c["source_id"])
    tol = getattr(spec, "lateness_tolerance_hours", None)
    need = dt.datetime.combine(day + dt.timedelta(days=2), dt.time(0)) + dt.timedelta(hours=float(tol or 0))
    timed = str(row.get("detected_as", "")).startswith(("freshness.", "ordering.", "stale."))
    if now >= need:
        if timed:
            return [f"  clock: this case is judged against the workspace clock ({now.isoformat(sep=' ', timespec='seconds')}"
                    f"{', replay' if ck.replay else ''}); that is past the period and its tolerance, nothing to set"]
        return []
    return [f"  clock: the workspace clock is {now.isoformat(sep=' ', timespec='seconds')}, before the case's period is due."
            f" Run:  pa clock set {need.isoformat(timespec='seconds')}"]


def inject(t: str) -> str:
    from ..readiness import workspace_settle
    from .scorer import load_mapping
    ws = _ws()
    act = _active(ws)
    if act:
        raise SystemExit(f"demo: {act['type']} was injected at {act['at']} and is not restored; "
                         "run `pa evaluation demo restore` first")
    cs, rows, d = cases()
    if t not in cs or not cs[t].get("mode"):
        raise SystemExit(f"demo: no case for {t!r}; `pa evaluation demo list` shows the types")
    c, row = cs[t], rows.get(t, {})
    sdata, files = case_files(ws, c, load_mapping(), S.DEFAULT_SEED)
    if not sdata.is_dir():
        raise SystemExit(f"demo: scenario {sdata} is not built; run `pa evaluation build --types {t}`")
    root = Path(ws.data_root)
    st_dir = _state(ws)
    shutil.rmtree(st_dir, ignore_errors=True)
    (st_dir / "originals").mkdir(parents=True)
    (st_dir / "snapshot.json").write_text(json.dumps(snapshot(ws)))
    done, lines = [], []
    doc = {"type": t, "at": dt.datetime.now().isoformat(timespec="seconds"), "results": str(d), "files": done}
    for rel in files:
        src, dst = sdata / rel, root / rel
        had = dst.is_file()
        if had and src.is_file() and _sha(src) == _sha(dst) and src.stat().st_mtime_ns == dst.stat().st_mtime_ns:
            continue                                    # this file of the case is the clean one
        rec = {"file": rel, "existed": had}
        if had:
            st = dst.stat()
            rec.update(size=st.st_size, mtime_ns=st.st_mtime_ns, atime_ns=st.st_atime_ns)
            keep = st_dir / "originals" / rel
            keep.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(dst, keep)
        if src.is_file():
            ss = src.stat()
            mtime = ss.st_mtime_ns
            same = had and _sha(src) == _sha(dst)
            if had and ss.st_size == rec["size"] and mtime == rec["mtime_ns"]:
                mtime += 1000                           # the same size at the same instant is still a new delivery
            _deliver(src, dst, (ss.st_atime_ns, mtime))
            rec["action"] = "delivered" if not had else ("delivered again, same content" if same else "replaced")
            when = dt.datetime.fromtimestamp(mtime / 1e9).isoformat(sep=" ", timespec="seconds")
            lines.append(f"  {rec['action']:<30} {rel}   ({ss.st_size} bytes, arrival time {when})")
        else:
            if had:
                dst.unlink()
            rec["action"] = "removed"
            lines.append(f"  {'removed' if had else 'absent already':<30} {rel}")
        done.append(rec)
        (st_dir / "active.json").write_text(json.dumps(doc, indent=1))
    (st_dir / "active.json").write_text(json.dumps(doc, indent=1))
    settle = workspace_settle(ws)
    out = [f"injected {t} into {root}  ({len(done)} file(s) changed; originals saved in {st_dir})", *lines, "",
           "what to watch for"]
    if c["mode"] == "synthetic":
        out.append("  no check should fire: this is a real event in correct data. In the evaluation a person "
                   "reports it;")
        out.append(f"  the report ended as: {row.get('outcome', '?')}")
        if str(row.get("business_alerts") or "").strip() not in ("", "0"):
            out.append(f"  business alerts: {row['business_alerts']} new one(s) in the evaluation, raised by the workspace's "
                       "business rules once the data is loaded (the Business page, `pa business alerts`); nothing is "
                       "changed and no data incident is opened")
    else:
        out.append(f"  detection: {row.get('detected_as', '?')} on {c['source_id']}, period {_period(c, row)}"
                   f" (a detection run starts about {settle:.0f} s after the file stops changing)")
        out.append(f"  pipeline:  {_pipeline(row)}")
        out.append(f"  outcome in the evaluation: {row.get('outcome', '?')}")
        if row.get("in_feed_and_digest") == "yes":
            out.append("  it ends without a person: look for it under \"Handled automatically\" and in the daily digest "
                       "(`pa alerts digest`)")
        if str(row.get("outcome", "")).startswith("asks a person"):
            out.append("  it waits for your decision on the incidents page: \"Load it\" (a proposal you approve) or "
                       "\"Ignore it\" (recorded in the contract)")
    out += _clock_note(ws, c, row)
    out += ["  where: `pa status`, the dashboard's incidents and proposals pages",
            "", "take it out again with: pa evaluation demo restore"]
    return "\n".join(out)


def restore() -> str:
    ws = _ws()
    act = _active(ws)
    if not act:
        return "demo: nothing is injected"
    root, st_dir = Path(ws.data_root), _state(ws)
    lines = []
    for rec in reversed(act["files"]):
        dst = root / rec["file"]
        if rec["existed"]:
            _deliver(st_dir / "originals" / rec["file"], dst, (rec["atime_ns"], rec["mtime_ns"]))
            lines.append(f"  put back   {rec['file']}")
        elif dst.is_file():
            dst.unlink()
            lines.append(f"  removed    {rec['file']}")
    before = json.loads((st_dir / "snapshot.json").read_text())
    diff = differences({k: list(v) for k, v in before.items()}, {k: list(v) for k, v in snapshot(ws).items()})
    if diff:
        return "\n".join([f"restored {act['type']}, but the data root is NOT what it was before the injection:",
                          *("  " + x for x in diff[:40]), f"the saved originals stay in {st_dir}"])
    with open(Path(ws.state) / "demo_history.jsonl", "a") as f:
        f.write(json.dumps({"type": act["type"], "injected_at": act["at"], "files": len(act["files"]),
                            "restored_at": dt.datetime.now().isoformat(timespec="seconds")}) + "\n")
    shutil.rmtree(st_dir)
    return "\n".join([f"restored {act['type']}: {len(act['files'])} file(s)", *lines,
                      f"verified: all {len(before)} files of {root} are identical (size, time, content) to their "
                      "state before the injection",
                      "the next detection pass sees the restored files and resolves what the injection raised; a "
                      "proposal still waiting is to be rejected, and an approved change stays (see the workspace's git)"])
