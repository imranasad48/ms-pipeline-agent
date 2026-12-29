"""Test-run a runtime pipeline outside Airflow, into a scratch warehouse.

    python -m pipeline_agent.runtime run --pipelines DIR --pid ID --contracts DIR --data-root DIR
                                         --warehouse DB --scratch DIR [--restricted GLOB ...]
                                         [--holds FILE] [--rewrite PLAN] [--cache DIR]
                                         [--run-id ID] [--out results.json]

The same code path as an Airflow run (extract, transform, validate, load through the Pipeline
object), with explicit locations instead of the workspace's. Generation jobs and healing use it
for every test run, so the results they compare are the runtime's own structured check results.

--out writes:
    {"run_id": ..., "results": {"step:extract": "pass"|"fail"|"skipped", ...,
                                "validate:<check id>": "pass"|"fail"|"skipped", ...},
     "errors": {"step:<phase>": "<error>"}, "checks": [<CheckResult>...],
     "run": {rows_read, rows_built, rows_written, sources: [...], ...}}
Every declared check appears under validate:, "skipped" when the run failed before validation.
Exit code 0 when every phase passed, 3 when the load was held (step:extract "held"), 1 otherwise.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import secrets
import sys
from pathlib import Path


def run(pipelines: Path, pid: str, locations, run_id: str | None = None, log=print) -> dict:
    from . import metadata as M
    from .dag import pipeline_object
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(Path(pipelines).resolve()))
    run_id = run_id or f"runner__{dt.datetime.now():%Y%m%dT%H%M%S}_{secrets.token_hex(2)}"
    results, errors, declared = {}, {}, []
    try:
        from .pipeline import PHASES
        from .. import timeline as TL
        with TL.span("import: the pipeline", pipeline=pid):
            pipe = pipeline_object(pid)
        from . import quarantine as Q
        raw = pipe.contract(locations)
        declared = [c["id"] for c in raw.get("validation_checks") or []] + Q.check_ids(raw)
        out = pipe.run(run_id, locations, origin="runner", log=log)
        results.update({f"step:{ph}": st for ph, st in out["phases"].items()})
        errors.update({f"step:{ph}": e for ph, e in out["errors"].items()})
    except Exception as e:                            # import or contract failure: nothing ran
        from .pipeline import PHASES
        results.update({f"step:{ph}": "fail" if i == 0 else "skipped" for i, ph in enumerate(PHASES)})
        errors["step:extract"] = f"{type(e).__name__}: {e}"
    run_rec = M.latest_run(locations.warehouse, pid)
    if run_rec and run_rec.get("run_id") != run_id:
        run_rec = None
    checks = (run_rec or {}).get("checks") or []
    by_id = {c["check_id"]: c for c in checks}
    if out_held := (locals().get("out") or {}).get("held"):
        errors["held"] = out_held
    for cid in list(dict.fromkeys(declared + list(by_id))):
        c = by_id.get(cid)
        results[f"validate:{cid}"] = "skipped" if c is None else ("pass" if c["passed"] else "fail")
    summary = None
    if run_rec:
        summary = {k: run_rec.get(k) for k in ("status", "phase", "rows_read", "rows_built", "rows_written",
                                                "checks_total", "checks_failed", "load_time", "error")}
        summary["sources"] = run_rec.get("sources")
        summary["quarantine"] = run_rec.get("quarantine")
    return {"run_id": run_id, "results": results, "errors": errors, "checks": checks, "run": summary}


def main(argv=None) -> int:
    from .context import RunLocations
    ap = argparse.ArgumentParser(prog="python -m pipeline_agent.runtime")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run", help="run all phases of one pipeline into a scratch warehouse")
    p.add_argument("--pipelines", type=Path, required=True, help="folder holding <pid>/pipeline.py")
    p.add_argument("--pid", required=True)
    p.add_argument("--contracts", type=Path, required=True)
    p.add_argument("--data-root", type=Path, required=True)
    p.add_argument("--warehouse", required=True, help="the storage to load into: a file, or a storage address")
    p.add_argument("--scratch", type=Path, required=True)
    p.add_argument("--restricted", action="append", default=[])
    p.add_argument("--holds", type=Path, help="a holds file (runtime/holds.py); default: nothing is held")
    p.add_argument("--rewrite", type=Path, help="a counterfactual plan (runtime/rewrite.py)")
    p.add_argument("--cache", type=Path, help="keep parsed source files here between runs (runtime/cache.py)")
    p.add_argument("--as-live", action="store_true", help="add to the table the run before left, as live loads do (with --cache)")
    p.add_argument("--run-id")
    p.add_argument("--out", type=Path)
    a = ap.parse_args(argv)
    from .context import address
    loc = RunLocations(a.data_root.resolve(), a.contracts.resolve(), address(a.warehouse),
                       a.scratch.resolve(), tuple(a.restricted),
                       holds=a.holds.resolve() if a.holds else None,
                       rewrite=a.rewrite.resolve() if a.rewrite else None,
                       cache=a.cache.resolve() if a.cache else None, as_live=bool(a.as_live))
    res = run(a.pipelines, a.pid, loc, a.run_id, log=lambda t: print(t, flush=True))
    if a.out:
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(json.dumps(res, indent=1, default=str))
    if res["errors"].get("held"):
        print(f"[runner] {res['errors']['held']}", flush=True)
        return 3
    bad = [k for k, v in res["results"].items() if k.startswith("step:") and v != "pass"]
    for k, e in res["errors"].items():
        print(f"[runner] {k} failed: {e}", flush=True)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
