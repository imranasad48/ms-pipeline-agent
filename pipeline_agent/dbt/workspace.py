"""The workspace's one dbt project (docs/dbt.md): <workspace>/dbt, written by the system from the
contracts and the model folders of every dbt pipeline, never by hand. `pa dbt sync` writes it again
(and says what changed); installing or removing a dbt pipeline does the same. It is what a person
or dbt's own tools read (`dbt docs`, `dbt ls`); a run builds from a copy of its own pipeline's part,
so a model of one pipeline that does not compile cannot stop another pipeline's load."""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

from ..contracts import kinds as K
from ..contracts import shared as SH
from . import project as P

RECORD = "pa_project.json"


def folder(ws) -> Path:
    return Path(ws.root) / "dbt"


def pipelines(ws) -> dict:
    """{pipeline id: its contract, shared sources resolved} for the workspace's dbt pipelines."""
    out = {}
    for f in sorted(Path(ws.contracts).glob("*.yaml")):
        try:
            raw = SH.load(f) or {}
        except Exception:                                     # noqa: BLE001  (a contract that cannot be read is not built)
            continue
        if isinstance(raw, dict) and "orchestration" in raw and K.is_dbt(raw):
            out[f.stem] = raw
    return out


def read(ws) -> dict | None:
    try:
        return json.loads((folder(ws) / RECORD).read_text())
    except (OSError, ValueError):
        return None


def _known(ws, contracts: dict) -> dict:
    """What the live raw layer calls the columns of these sources ({} before anything was loaded)."""
    from .. import columns as COL
    from ..runtime import metadata as M
    try:
        store = M.storage(ws.warehouse).sibling(K.RAW)
        return {str(s["id"]): COL.register(store, str(s["id"])) for raw in contracts.values() for s in raw.get("sources") or []}
    except Exception:                                         # noqa: BLE001  (a folder of its own, without a storage)
        return {}


def sync(ws, log=print) -> dict:
    """Write <workspace>/dbt from the contracts. {"pipelines", "changed", "fingerprint", "problems"}."""
    contracts = pipelines(ws)
    d = folder(ws)
    before = read(ws) or {}
    if not contracts:
        if d.exists():
            import shutil
            shutil.rmtree(d)
            log(f"dbt: no dbt pipeline in this workspace: {d} removed")
        return {"pipelines": [], "changed": bool(before), "fingerprint": None, "problems": []}
    good, bad = {}, []
    for pid, raw in contracts.items():
        why = P.problems(raw, Path(ws.pipelines) / pid)
        if why:
            bad += [f"{pid}: {m}" for m in why]
        else:
            good[pid] = raw
    made = P.assemble(d, good, {pid: Path(ws.pipelines) / pid for pid in good}, _known(ws, good))
    doc = {"written_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
           "fingerprint": made["fingerprint"], "pipelines": sorted(good), "left_out": bad,
           "tables": made["tables"], "tests": len(made["checks"])}
    changed = before.get("fingerprint") != doc["fingerprint"] or before.get("pipelines") != doc["pipelines"]
    if changed or not before:
        (d / RECORD).write_text(json.dumps(doc, indent=1, sort_keys=True))
    else:
        (d / RECORD).write_text(json.dumps({**doc, "written_at": before["written_at"]}, indent=1, sort_keys=True))
    # the workspace's friendly names as descriptions, for a person who reads the project. Written after
    # the fingerprint was taken: words are not part of what a build depends on (pipeline_agent/names.py)
    from .. import names as N
    described = N.describe_project(d, N.load(ws.contracts))
    log(f"dbt: {d}: {len(good)} pipeline(s), {doc['tests']} test(s)" + (", changed" if changed else ", unchanged")
        + (f", {described} description(s) from the workspace's names" if described else ""))
    for m in bad:
        log(f"dbt: left out: {m}")
    return {"pipelines": sorted(good), "changed": changed, "fingerprint": doc["fingerprint"], "problems": bad}


def drop_unused(contracts, ready, log=print) -> list:
    """Drop the raw and cleaned tables of sources that no dbt pipeline among these contracts reads
    any more (after a pipeline was removed). ``ready`` is the live storage of the ready layer.
    Returns ["<layer>.<table>", ...] dropped."""
    import types
    used = set()
    for raw in pipelines(types.SimpleNamespace(contracts=contracts)).values():
        for src in raw.get("sources") or []:
            if isinstance(src, dict) and src.get("id"):
                used.add(str(src["id"]))
    out = []
    for layer in (K.RAW, K.CLEANED):
        st = ready.sibling(layer)
        if not st.exists():
            continue
        for t in st.tables():
            if t not in used:
                st.drop_table(t)
                out.append(f"{layer}.{t}")
                log(f"dropped {layer} table '{t}': no dbt pipeline reads that source any more")
    return out


def enabled(ws) -> bool:
    """Did a person turn dbt on for this workspace (`pa dbt enable`: workspace.yaml `dbt: {enabled: true}`)."""
    return bool((ws.cfg.get("dbt") or {}).get("enabled"))


def enable(ws) -> bool:
    """Record `dbt: {enabled: true}` in workspace.yaml, leaving every other line as it is. Returns
    whether anything changed."""
    import yaml
    if enabled(ws):
        return False
    f = Path(ws.root) / "workspace.yaml"
    out, skipping = [], False
    for line in f.read_text().splitlines():
        if skipping and (line.startswith((" ", "\t")) or not line.strip()):
            continue
        skipping = line.startswith("dbt:")
        if not skipping:
            out.append(line)
    while out and not out[-1].strip():
        out.pop()
    tmp = f.with_suffix(".yaml.tmp")
    tmp.write_text("\n".join(out) + "\n" + yaml.safe_dump({"dbt": {"enabled": True}}, sort_keys=False))
    tmp.replace(f)
    return True


def command(ws, action: str) -> int:
    if action == "enable":
        from ..airflow import compose
        changed = enable(ws)
        from .. import workspace as W
        ws = W.load(ws.root)
        print(("recorded in workspace.yaml: dbt is on for this workspace. " if changed else "dbt is on already. ")
              + f"Its Airflow runs the image {compose.image(ws)} from the next start: `pa down`, then `pa up` "
                "(the first start builds the image, a few minutes).")
        return 0
    if action == "sync":
        return 1 if sync(ws)["problems"] else 0
    doc = read(ws)
    have = pipelines(ws)
    if not have:
        print("this workspace has no dbt pipeline")
        return 0
    if not doc:
        print(f"{len(have)} dbt pipeline(s), but {folder(ws)} was never written: run `pa dbt sync`")
        return 1
    print(f"dbt project {folder(ws)}  (written {doc['written_at']}, {doc['tests']} test(s))")
    for pid in doc["pipelines"]:
        t = doc["tables"][pid]
        print(f"  {pid}")
        for layer in (K.RAW, K.CLEANED, K.READY):
            print(f"    {layer:<8} {', '.join(t[layer]) or '-'}")
    for m in doc.get("left_out") or []:
        print(f"  left out: {m}")
    missing = sorted(set(have) - set(doc["pipelines"]))
    if missing:
        print(f"  not in the project yet: {', '.join(missing)} (run `pa dbt sync`)")
    return 0
