"""CLI:  pa evaluation [--home DIR] {build,run-detection,score,run-healing,report} ...
(alias: python -m pipeline_agent.evaluation). Paths: see settings.py (evaluation home)."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import yaml

from . import settings as S


def _types(a):
    from .builder import resolve_types
    return resolve_types(a.types)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="pa evaluation")
    ap.add_argument("--home", help="evaluation home (default: $PA_EVALUATION_DIR / workspace evaluation_dir)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(p, repeats=False):
        p.add_argument("--types", required=True, help="comma list or 'all'")
        p.add_argument("--seed", type=int, default=S.DEFAULT_SEED)

    p = sub.add_parser("build"); common(p)
    p.add_argument("--end-date", default=S.DEFAULT_END_DATE)
    p.add_argument("--force", action="store_true")
    p = sub.add_parser("run-detection"); common(p)
    p.add_argument("--learned", type=Path, default=None,
                   help="learned/ folder to detect with instead of the workspace's (experiments)")
    p.add_argument("--self-learned", action="store_true",
                   help="experiment: learn from each scenario's own contaminated data first")
    p.add_argument("--incidents-dir", type=Path, default=None,
                   help="write <dir>/<type>.db instead of the scenario's incidents.db (experiments)")
    p = sub.add_parser("score"); common(p)
    p.add_argument("--mapped-sources-only", action="store_true",
                   help="precision over incidents on sources named in mapping.yaml artifact_sources only "
                        "(a workspace can watch sources the evaluation never injects into)")
    p.add_argument("--mapping", type=Path, default=None, help="mapping file instead of the home's mapping.yaml")
    p.add_argument("--incidents-dir", type=Path, default=None, help="score <dir>/<type>.db (experiments)")
    p.add_argument("--out", type=Path, default=None, help="per-type JSON results here (default: results/)")
    p = sub.add_parser("run-healing"); common(p)
    p.add_argument("--repeats", type=int, default=1)
    p.add_argument("--no-manifest", action="store_true", help="ablation: agent gets no manifest")
    p.add_argument("--pipeline-ref", default=None,
                   help="workspace git ref whose pipelines/ + contracts/ the agent is graded against "
                        "(default: the last workspace commit before the first applied proposal, else HEAD; "
                        "'' = the live workspace files)")
    p = sub.add_parser("healing", help="one case per type through the production healing path, "
                                       "judged by ground truth (healing_eval.py)"); common(p)
    p.add_argument("--stage", default="all", choices=["all", "select", "prepare", "heal", "judge", "report", "clean"],
                   help="clean: remove what the scratch workspaces keep in a cloud warehouse (their own datasets)")
    p.add_argument("--storage", default=None, choices=["local", "bigquery"],
                   help="the scratch workspaces' storage (default: the kind the workspace uses; each scratch "
                        "workspace has its own two areas, never the workspace's)")
    p.add_argument("--cases", type=Path, default=None, help="reuse this selection (cases.json) instead of selecting")
    p.add_argument("--scratch", type=Path, default=None, help="scratch workspaces here (default: results/healing_eval/work)")
    p.add_argument("--out", type=Path, default=None, help="tables and evidence here (default: results/healing_eval)")
    p.add_argument("--max-agent-runs", type=int, default=None, help="stop before exceeding this many agent runs")
    p.add_argument("--keep-storage", action="store_true",
                   help="keep the scratch workspaces' cloud datasets after a full run (default: each case's are "
                        "removed once it is judged, and the rest when the report is written)")
    p = sub.add_parser("demo", help="put one evaluated case into the current workspace's data root, and take it out")
    p.add_argument("action", choices=["list", "inject", "restore", "sweep"])
    p.add_argument("--others-changed", action="store_true",
                   help="restore: other files of the data folder changed meanwhile for another reason; leave them as they are")
    p.add_argument("type", nargs="?", help="the failure type to inject")
    p.add_argument("--source", default="", help="inject: make the fault in this source (a workspace's own cases)")
    p.add_argument("--types", default="all", help="sweep: comma list of types (default: every type of the demo list)")
    p.add_argument("--out", type=Path, default=None, help="sweep: results here (default: results/live_sweep)")
    p.add_argument("--reason", default=None, help="sweep: the reason recorded with every rejection (default: live sweep)")
    p.add_argument("--max-agent-runs", type=int, default=None,
                   help="sweep: stop before the cases run so far and the next would need more healing-agent runs")
    p = sub.add_parser("business", help="the workspace's business rules on the real-world-event scenarios: how many "
                                        "injected events raise a business alert (business_arm.py)")
    p.add_argument("--types", default="", help="comma list (default: every domain-event type of the mapping)")
    p.add_argument("--seed", type=int, default=S.DEFAULT_SEED)
    p.add_argument("--out", type=Path, default=None, help="results here (default: results/business)")
    p = sub.add_parser("report")
    p.add_argument("--seed", type=int, default=S.DEFAULT_SEED)
    a = ap.parse_args(argv)
    if a.home or S.HOME is None:
        S.configure(a.home)
    if a.cmd != "demo":                                 # the demonstration also works where nothing was evaluated
        S.require("HOME")

    if a.cmd == "build":
        from .builder import build_scenario
        for t in _types(a):
            build_scenario(t, a.seed, a.end_date, force=a.force)
    elif a.cmd == "run-detection":
        from .detection_arm import run_detection
        for t in _types(a):
            run_detection(t, a.seed, learned=a.learned, incidents_dir=a.incidents_dir,
                          self_learned=a.self_learned)
    elif a.cmd == "score":
        from .scorer import score_types
        from .report import print_detection_table
        mapping = yaml.safe_load(a.mapping.read_text()) if a.mapping else None
        print_detection_table(score_types(_types(a), a.seed, mapping=mapping, out_dir=a.out,
                                          mapped_sources_only=a.mapped_sources_only,
                                          incidents_dir=a.incidents_dir))
    elif a.cmd == "run-healing":
        from .healing_arm import run_healing
        for t in _types(a):
            run_healing(t, a.seed, a.repeats, a.no_manifest, **({} if a.pipeline_ref is None else {"pipeline_ref": a.pipeline_ref}))
    elif a.cmd == "healing":
        from .healing_eval import run
        text = run(_types(a), a.seed, a.stage, a.scratch, a.cases, a.out, a.max_agent_runs, storage=a.storage,
                   keep_storage=a.keep_storage)
        if text:
            print(text)
    elif a.cmd == "demo":
        from . import demo
        if a.action == "inject" and not a.type:
            ap.error("demo inject needs a type (see `demo list`)")
        if a.action == "sweep":
            from . import sweep
            print(sweep.run(a.type or a.types, a.out, a.max_agent_runs, reason=a.reason))
            return 0
        print({"list": demo.list_cases, "restore": lambda: demo.restore(others=a.others_changed)}[a.action]() if a.action != "inject"
              else demo.inject(a.type, a.source))
    elif a.cmd == "business":
        from .business_arm import run
        from .scorer import load_mapping
        types = [t for t in a.types.split(",") if t] or [t for t, m in load_mapping()["types"].items()
                                                         if m.get("kind") == "domain_event"]
        s = run(types, a.seed, a.out)
        print(f"\nclean data raises {s['clean_alerts']} business alert(s): "
              + ", ".join(f"{r['id']} {r['clean_alerts']}" for r in s["rules"]))
        print(f"{s['raised']} of {s['injections']} injected real-world events raise a business alert")
    elif a.cmd == "report":
        from .report import write_report
        print(write_report(a.seed))
    return 0


if __name__ == "__main__":
    sys.exit(main())
