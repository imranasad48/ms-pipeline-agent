"""Is a table that takes in only its new rows still what a full rebuild would give?

Every load answers that with counts and sums per period (additions.py: the reconcile). This module says
what the answer means for a person (``finding``: a difference is told, whatever the load did about it) and
makes the full comparison when a person asks (``full``): the whole table is built from every file in the
workspace's test area and compared with the live one row by row. The live table is only read.
"""
from __future__ import annotations

import datetime as dt
import json
import secrets
import sys
from pathlib import Path

from ..contracts import shared as SH
from ..runtime import incremental as INC
from ..runtime import metadata as M
from . import onlynew as ON

CHECK, FAMILY = "run_health.sums_differ", "run_health"
FULL = "compared"                                  # _pa_load_work.how of a full comparison


def finding(warehouse, pipeline_id: str, table: str) -> dict | None:
    """What the last load's proof (or a full comparison since) saw; None when the table equals the whole query."""
    w = ON.work_of(M.storage(warehouse), pipeline_id)
    if not w or w["same"] in (None, 1):
        return None
    d = w["detail"]
    off = d.get("off") or []
    text = (d.get("text") if w["how"] == FULL else
            f"With only the new rows added, {table} did not have the counts and sums of a full build in {len(off)} "
            f"period(s){' (' + ', '.join(str(o[0] or 'the whole table') for o in off[:5]) + ')' if off else ''}. The same "
            "load built the whole table again, so the table in use is right.")
    return {"source_id": f"warehouse.{table}", "check_id": CHECK, "family": FAMILY, "severity": "info",
            "expected": {"equal_to": "a full rebuild"}, "observed": {"text": text, "periods": off[:20], "run_id": w["run_id"]},
            "files": [table], "fingerprint": f"sums:{w['run_id']}"}


def record(warehouse, pipeline_id: str, run_id: str, same: bool, detail: dict) -> None:
    M._exec(warehouse, [*[[s, []] for s in ON.DDL.split(";") if s.strip()],
                        ["INSERT OR REPLACE INTO _pa_load_work VALUES (?,?,?,?,?,?,?,?,?,?)",
                         [pipeline_id, run_id, FULL, "a person asked for the full comparison", None, 0, 0, int(same),
                          json.dumps(detail, default=str), M.utc_now()]]])


def full(ws, pid: str, log=print) -> dict:
    """{"ok": could it be compared, "same", "text", ...}. A difference also asks for a full rebuild."""
    from ..runtime import context as C
    from ..runtime.dag import pipeline_object
    from ..runtime.storage import workspace as SW
    root = str(Path(ws.pipelines).resolve())
    if root not in sys.path:
        sys.path.insert(0, root)
    p = pipeline_object(pid)
    raw = SH.load(Path(ws.contracts) / f"{pid}.yaml") or {}
    table, ltc = raw["destination"]["table"], raw["destination"].get("load_time_column")
    scope = f"compare_{pid}_{secrets.token_hex(3)}"
    run_id = C.test_run_id(scope, f"{dt.datetime.now():%Y%m%dT%H%M%S}")
    loc = C.from_workspace(ws)
    live, before = SW.live(ws), INC.read_state(loc.warehouse, pid)
    if not before["meta"]:
        return {"ok": False, "same": None, "text": f"{table} has not been loaded yet: there is nothing to compare."}
    try:
        res = p.run(run_id, loc, origin="compare", log=log)
        if res["errors"] or res.get("held"):
            return {"ok": False, "same": None, "text": "The full build in the test area did not finish: "
                    + (res.get("held") or "; ".join(f"{k}: {v}" for k, v in res["errors"].items()))[:600]}
        test = SW.test(ws, scope)
        mine = INC.read_state(test.address, pid)
        after = INC.read_state(loc.warehouse, pid)
        digests = lambda s: {k: r.get("digest") for k, r in s["files"].items()}                     # noqa: E731
        if digests(mine) != digests(after) or after["meta"].get("last_run_id") != before["meta"].get("last_run_id"):
            return {"ok": False, "same": None, "text": f"The files changed since {table} was last loaded, so the two "
                    "cannot be compared now. Ask again after the next load."}
        got = SW.compare(test, live, table, ignore=(ltc,) if ltc else ())
    finally:
        SW.clean(ws, scope)
    out = {"ok": True, "same": bool(got["identical"]), "text": got["text"], "rows": got.get("live_rows"),
           "added": got.get("added"), "removed": got.get("removed")}
    if not out["same"]:
        doc = INC.write_request(ws.state / "internal" / "backfill", pid, None, by="the full comparison found a difference")
        out["request"] = doc["id"]
        out["text"] += " A full rebuild was asked for: the next load does it."
    record(loc.warehouse, pid, f"compare__{secrets.token_hex(4)}", out["same"], out)
    return out
