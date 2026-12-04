"""A pipeline's load mode, switched by proof: `pa pipelines load-mode` and `pa pipelines backfill`.

``incremental`` is granted, never declared. ``switch`` runs the independence test
(runtime/pipeline.py ``Pipeline.prove``: on the workspace's whole history, the table built from all
files together must be the union of the tables built period by period) and writes
``destination.mode: incremental`` into the contract only when it passes. Otherwise the contract is
left as it is and the answer says what differs. ``full_refresh`` is always allowed.

The contract is changed in its text (only the mode value), then read back and compared with the
contract it was: nothing else may differ. The next run sees a changed contract and rebuilds the
table in full, which proves independence again on the data of that moment.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import yaml

MODES = {"incremental": "incremental", "full": "full_refresh", "full_refresh": "full_refresh"}


def set_mode_text(text: str, mode: str) -> str:
    """The contract text with destination.mode set (inline or block mapping)."""
    lines = text.split("\n")
    at = next((i for i, ln in enumerate(lines) if re.match(r"^destination\s*:", ln)), None)
    if at is None:
        raise ValueError("the contract has no destination")
    end = at + 1
    while end < len(lines) and (not lines[end].strip() or lines[end][:1] in " \t#"):
        end += 1
    block = "\n".join(lines[at:end])
    if re.search(r"\bmode\s*:\s*[A-Za-z_]+", block):
        new = re.sub(r"(\bmode\s*:\s*)[A-Za-z_]+", lambda m: m.group(1) + mode, block, count=1)
    elif "{" in lines[at]:
        close = block.rindex("}")
        new = block[:close].rstrip() + f", mode: {mode}" + block[close:]
    else:
        indent = re.match(r"^(\s+)", lines[at + 1]).group(1) if end > at + 1 else "  "
        new = block.rstrip("\n") + f"\n{indent}mode: {mode}"
    return "\n".join(lines[:at] + new.split("\n") + lines[end:])


def write_mode(contract: Path, mode: str) -> bool:
    """Set the mode in the contract file; False when it already had it."""
    text = contract.read_text()
    old = yaml.safe_load(text)
    if (old.get("destination") or {}).get("mode", "full_refresh") == mode:
        return False
    new_text = set_mode_text(text, mode)
    new = yaml.safe_load(new_text)
    want = {**old, "destination": {**old["destination"], "mode": mode}}
    if new != want:
        raise ValueError(f"{contract.name}: the load mode could not be set without changing something else")
    from .contracts.schema import validate_contract
    errs = validate_contract(new)
    if errs:
        raise ValueError(f"{contract.name}: {errs[0]}")
    tmp = contract.with_name(f".{contract.name}.tmp")
    tmp.write_text(new_text)
    tmp.replace(contract)
    return True


def prove(ws, pid: str, log=print) -> dict:
    """The independence test of one workspace pipeline on the workspace's data (loads nothing)."""
    from .runtime import context as C
    from .runtime.dag import pipeline_object
    sys.dont_write_bytecode = True
    root = str(Path(ws.pipelines).resolve())
    if root not in sys.path:
        sys.path.insert(0, root)
    for name in [m for m in sys.modules if m == pid or m.startswith(pid + ".")]:
        del sys.modules[name]                               # the code as it is on disk now
    return pipeline_object(pid).prove(C.from_workspace(ws), log=log)


def switch(ws, pid: str, mode: str, log=print) -> dict:
    """{"ok", "changed", "mode", "message", "periods"}: test, then switch only if it passed."""
    mode = MODES[mode]
    contract = Path(ws.contracts) / f"{pid}.yaml"
    if mode == "full_refresh":
        return {"ok": True, "changed": write_mode(contract, mode), "mode": mode, "periods": [],
                "message": "every run rebuilds the table from all files"}
    res = prove(ws, pid, log)
    if not res["ok"]:
        return {"ok": False, "changed": False, "mode": "full_refresh", "periods": res["periods"],
                "message": res["message"], "blocked": res.get("blocked") or []}
    return {"ok": True, "changed": write_mode(contract, mode), "mode": mode, "periods": [],
            "message": res["message"], "n_periods": res["n_periods"], "rows": res["rows"]}
