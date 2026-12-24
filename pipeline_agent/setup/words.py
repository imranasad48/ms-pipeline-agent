"""Friendly names and meanings for a workspace that already has its pipelines.

``propose`` runs the setup agent's ``names`` task: it is given what the contracts declare (every
source and ready-to-use table with its columns), what each table is for as its contract says, and
the deterministic profile of the sources (real example values); it answers with a name and a
meaning for each. The rules then keep only what the workspace has (names.py), and the result is a
names document a person reads and applies with `pa names apply --file F` (words only: nothing a
table, a check or a detection result is made from reads them).
"""
from __future__ import annotations

from pathlib import Path

import yaml

from .. import names as N
from . import agent as A


def context(ws, profile: bool = True) -> dict:
    """What the agent is given about the workspace."""
    from ..contracts import shared as SH
    from ..profiling import profile as PR
    declared = N.declared(ws.contracts)
    briefs, source_of = {}, {}
    for p in sorted(Path(ws.contracts).glob("*.yaml")):
        try:
            raw = SH.load(p)
        except (OSError, yaml.YAMLError):
            continue
        if not isinstance(raw, dict) or "destination" not in raw:
            continue
        table = str((raw.get("destination") or {}).get("table") or raw.get("pipeline_id"))
        srcs = [str(s["id"]) for s in raw.get("sources") or [] if isinstance(s, dict) and s.get("id")]
        briefs[table] = {"what_it_is_for": str(raw.get("brief") or "").strip()[:1200], "built_from": srcs,
                         "checks": [str(c.get("description")) for c in raw.get("validation_checks") or []
                                    if isinstance(c, dict) and c.get("description")][:20]}
        for s in srcs:
            source_of.setdefault(s, []).append(table)
    doc = {"sources": {k: sorted(v) for k, v in declared["sources"].items()},
           "tables": {k: sorted(v) if v else [] for k, v in declared["tables"].items()}}
    ctx = {"declared.json": doc, "briefs.json": briefs,
           "current.json": N.load(ws.contracts).doc(),
           "said.txt": "(the person has not described the business; use the briefs and the data)"}
    if profile:
        try:
            prof = PR.profile_sources(sorted(declared["sources"]), ws.data_root, ws.contracts, ws.restricted_files)
            ctx["profile.md"] = PR.render_markdown(prof)
        except Exception as ex:                           # noqa: BLE001  (the names are then made from the contracts)
            ctx["profile.md"] = f"(the sources could not be profiled: {type(ex).__name__})"
    return ctx


def unnamed(ws) -> list:
    """The sources and tables of the workspace's contracts that have no friendly name yet."""
    have = N.load(ws.contracts).doc()
    return [ident for section in ("sources", "tables") for ident in N.declared(ws.contracts)[section]
            if not ((have.get(section) or {}).get(ident) or {}).get("name")]


def propose(ws, argv: list | None = None, profile: bool = True) -> dict:
    """{"ok", "doc" (a names document that is valid for the workspace), "dropped", "missing" (what
    has no name yet), "error", "dir", "seconds"}."""
    res = A.run(A.AgentConfig(ws, argv), "names", context(ws, profile))
    if not res["ok"]:
        return {"ok": False, "doc": {}, "dropped": [], "missing": [], "error": res["error"], "dir": res["dir"],
                "seconds": res["seconds"]}
    doc, dropped = A.check_names(res["answer"], ws.contracts)
    declared = N.declared(ws.contracts)
    missing = []
    for section in ("sources", "tables"):
        for ident, cols in declared[section].items():
            entry = (doc.get(section) or {}).get(ident) or {}
            if not entry.get("name"):
                missing.append(f"{section[:-1]} {ident}")
            for c in sorted(cols or ()):
                if not ((entry.get("columns") or {}).get(c) or {}).get("name"):
                    missing.append(f"{section[:-1]} {ident}, column {c}")
    errors = N.validate(doc, ws.contracts)
    return {"ok": not errors, "doc": doc, "dropped": dropped, "missing": missing, "error": "; ".join(errors[:5]),
            "dir": res["dir"], "seconds": res["seconds"]}
