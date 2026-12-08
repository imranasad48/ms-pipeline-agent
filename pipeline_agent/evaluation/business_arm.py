"""Business alerts on the real-world-event scenarios (brief V1, parts 5 and 7).

A real-world event is correct when the workspace's business rules raise an alert for it (where a
rule covers it), detection does not flag it as a data error, and nothing is altered. This arm
measures the first part:

  1. the workspace's business rules are evaluated on the workspace's own warehouse (the clean data
     as loaded): the alerts clean data raises;
  2. for each domain-event scenario, the pipelines that load the tables the rules read are run on
     the scenario's data into a scratch warehouse (the workspace's own pipelines and contracts,
     unchanged), and the rules are evaluated there;
  3. the alerts the scenario raises that clean data does not are handed to the scorer
     (scorer.score_business), the only code that reads the answer key, which says for each injected
     event whether one of them is about it.

Nothing is written to the workspace or its warehouse.
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import yaml

from .. import business as B
from .. import clock as CK
from ..contracts import shared as SH
from . import settings as S
from .healing_eval import Ctx, loaded, run_pipe
from .scorer import explain_not_raised, load_mapping, score_business


def rule_tables(rule: dict) -> set:
    out = {rule["table"]}
    for k in ("limit", "reference"):
        if isinstance(rule.get(k), dict) and rule[k].get("table"):
            out.add(rule[k]["table"])
    return out


def feeds(contracts_dir) -> dict:
    """{destination table: (pipeline id, {source ids})} from the workspace's contracts."""
    out = {}
    for p in sorted(Path(contracts_dir).glob("*.yaml")):
        try:
            raw = SH.load(p) or {}
        except (OSError, yaml.YAMLError):
            continue
        t = (raw.get("destination") or {}).get("table")
        if t:
            out[t] = (str(raw.get("pipeline_id") or p.stem), {s["id"] for s in raw.get("sources") or [] if s.get("id")})
    return out


def flat(found: dict, rules: list) -> dict:
    """{alert id: alert} from an evaluation result."""
    by = {r["id"]: r for r in rules}
    out = {}
    for rid, ms in found.items():
        if not isinstance(ms, list):
            continue
        for m in ms:
            out[B.alert_id(rid, m["entity"], m["day"])] = {
                "rule_id": rid, "tables": sorted(rule_tables(by[rid])), "entity": m["entity"], "day": m["day"],
                "rows": m["rows"], "message": B.text_for(by[rid], m)}
    return out


def run(types: list, seed: int | None = None, out: Path | None = None) -> dict:
    ctx = Ctx(seed)
    out = Path(out) if out else S.require("RESULTS_DIR") / "business"
    out.mkdir(parents=True, exist_ok=True)
    rules = B.load(ctx.ws_root)["rules"]
    if not rules:
        raise SystemExit("the workspace has no business rules (pa business add ...)")
    as_of = CK.load(ctx.ws_root).now()
    fd = feeds(ctx.ws.contracts)
    need = sorted({fd[t][0] for r in rules for t in rule_tables(r) if t in fd})
    clean_found = B.evaluate(ctx.ws.warehouse, rules, as_of)
    clean = flat(clean_found, rules)
    per_rule = {r["id"]: len(clean_found.get(r["id"]) or []) if isinstance(clean_found.get(r["id"]), list) else None
                for r in rules}
    (out / "clean.json").write_text(json.dumps({"as_of": as_of.isoformat(), "alerts": len(clean), "per_rule": per_rule,
                                                "list": sorted(clean.values(), key=lambda a: (a["rule_id"], a["day"]))},
                                               indent=1, default=str))
    mapping = load_mapping()
    results = []
    for t in types:
        work = out / "work" / t
        shutil.rmtree(work, ignore_errors=True)
        work.mkdir(parents=True)
        wh = work / "warehouse.db"
        failed = []
        for pid in need:
            res = run_pipe(ctx, ctx.ws_root, pid, ctx.scenario_data(t), work, pid, warehouse=wh)
            if not loaded(res):
                failed.append(pid)
        found = B.evaluate(wh, rules, as_of)
        got = flat(found, rules)
        new = {k: v for k, v in got.items() if k not in clean}
        res = score_business(t, ctx.seed, list(new.values()), {tb: sorted(v[1]) for tb, v in fd.items()}, mapping)
        if res["injections"] > res["raised"]:               # why not: the scorer's own explanation, from the loaded data
            why = explain_not_raised(t, ctx.seed, list(new.values()), {tb: sorted(v[1]) for tb, v in fd.items()},
                                     mapping, rules, wh, ctx.ws.warehouse, as_of)
            res["not_raised_why"] = {"reasons": why["reasons"], "detail": why["detail"]}
        res.update(alerts=len(got), new_alerts=len(new), gone_alerts=len([k for k in clean if k not in got]),
                   pipelines_not_loaded=failed,
                   new_per_rule={r["id"]: sum(1 for a in new.values() if a["rule_id"] == r["id"]) for r in rules})
        (out / f"{t}.json").write_text(json.dumps(res, indent=1, default=str))
        shutil.rmtree(work, ignore_errors=True)
        results.append(res)
        print(f"[business] {t}: {res['raised']}/{res['injections']} injected events raise a business alert "
              f"({res['new_alerts']} alert(s) that clean data does not raise)")
    shutil.rmtree(out / "work", ignore_errors=True)
    summary = {"rules": [{"id": r["id"], "name": r["name"], "when": B.describe(r), "clean_alerts": per_rule[r["id"]]}
                         for r in rules],
               "clean_alerts": len(clean), "scenarios": results,
               "injections": sum(r["injections"] for r in results), "raised": sum(r["raised"] for r in results)}
    (out / "summary.json").write_text(json.dumps(summary, indent=1, default=str))
    return summary
