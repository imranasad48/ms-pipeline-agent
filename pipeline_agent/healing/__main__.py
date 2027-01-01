"""CLI:  pa heal {heal,heal-next,baseline,list,show,apply,reject} ...   (alias: python -m pipeline_agent.healing)

Healing normally needs no command: the service queues one heal job per incident group and its
worker runs it (`run-job` below is what the worker executes). `heal` / `heal-next` run one heal by
hand; `apply` / `reject` are the human decision, exactly as on the dashboard.

`baseline` runs each pipeline (no agent) through the same runner healing uses, on the full data
root into a scratch warehouse, and lists every phase and every declared check with pass/fail.

NOTE (research design): healing code and the healing agent must NEVER read a file matching the
workspace's `restricted_files` (the evaluation answer key). Nothing here opens one; case assembly
copies only files named by the incident/manifest and refuses any restricted path.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .proposals import apply_proposal, list_proposals, proposal_dir, reject_proposal
from .report import print_list, print_open_incidents
from .settings import Settings


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="pa heal")
    ap.add_argument("--workspace", type=Path, help="workspace (default: $PA_WORKSPACE / nearest workspace.yaml)")
    ap.add_argument("--data-root", type=Path, help="data root override (default: the workspace's)")
    ap.add_argument("--incidents-db", type=Path)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("heal"); p.add_argument("--incident-id", required=True)
    p.add_argument("--no-manifest", action="store_true",
                   help="ablation: leave the pipeline manifest out of the agent's staged case")
    p = sub.add_parser("heal-next",
                       help="heal the oldest open warn/critical incident (skips run_health.*)")
    p.add_argument("--dry-run", action="store_true", help="only explain which incident would be picked")
    p.add_argument("--no-manifest", action="store_true")
    p = sub.add_parser("baseline", help="every pipeline's checks, one by one, without an agent")
    p.add_argument("pipelines", nargs="*", help="pipeline ids (default: every pipeline with a contract)")
    p.add_argument("--json", type=Path, help="also write the results here")
    p = sub.add_parser("list")
    p.add_argument("--open-incidents", action="store_true",
                   help="show open incidents (oldest first) instead of proposals")
    p = sub.add_parser("show"); p.add_argument("proposal_id")
    p = sub.add_parser("apply"); p.add_argument("proposal_id")
    p.add_argument("--force-drift", action="store_true")
    p.add_argument("--confirm-redefined", default="", metavar="A,B",
                   help="the second confirmation for a proposal that redefines checks: name each of them")
    p.add_argument("--tried", "--unproven", dest="unproven", default="", metavar="WORDS",
                   help="for a change there is an objection to: \"approve all the same\"")
    p = sub.add_parser("run-job", help="(used by the service's worker) heal the incidents of one group")
    p.add_argument("--incidents", required=True, help="comma-separated incident ids (one pipeline, one period)")
    p.add_argument("--result", type=Path, required=True)
    p.add_argument("--marker", type=Path, help="written with the proposal id as soon as the case exists")
    p.add_argument("--no-agent", action="store_true", help="triage only (policy keeps these checks from the agent)")
    p.add_argument("--policy-quarantine", default="", metavar="JSON",
                   help="the treatment policy says to set the affected rows aside: {incident id: largest share}; "
                        "no agent runs, the rule the finding points at is staged and validated")
    p.add_argument("--leave-out", default="", metavar="JSON",
                   help="a person named rows of one file to leave out: {file, rows, note, by}; no agent runs")
    p = sub.add_parser("reject"); p.add_argument("proposal_id"); p.add_argument("--reason", required=True)
    p = sub.add_parser("load-anyway", help="release the hold an open incident puts on its pipeline's load")
    p.add_argument("incident_id")
    p = sub.add_parser("this", help="send a backlog incident (found when its source was first evaluated) "
                                    "through the normal queue: triage, heal, alert")
    p.add_argument("incident_id")
    p = sub.add_parser("confirm", help="rows set aside pending confirmation are bad: they stay set aside, "
                                       "the incident is resolved")
    p.add_argument("incident_id"); p.add_argument("--note", default="")
    p = sub.add_parser("release", help="rows set aside pending confirmation are real: the rule is removed "
                                       "(validated first) and they load")
    p.add_argument("incident_id"); p.add_argument("--note", required=True, help="why the values are real")
    p = sub.add_parser("leave-out", help="leave out rows of one file of a finding: the change is prepared and tried, "
                                         "and waits for your approval")
    p.add_argument("incident_id"); p.add_argument("--rows", required=True, help="row numbers, the first row of the file is 1: 3, 7-9")
    p.add_argument("--file", default="", help="the file, when the finding names several"); p.add_argument("--note", default="")
    p = sub.add_parser("reopen", help="open a closed finding again: it waits for you")
    p.add_argument("incident_id"); p.add_argument("--note", default="", help="why")
    p = sub.add_parser("report", help="report an incident no check raised; only a person closes it")
    p.add_argument("--pipeline", required=True); p.add_argument("--source", required=True)
    p.add_argument("--period", required=True); p.add_argument("--text", required=True, help="what you saw")
    p = sub.add_parser("resolve", help="close an incident a person reported, or one that waits for a person")
    p.add_argument("incident_id"); p.add_argument("--note", default="")
    p = sub.add_parser("set-aside", help="the rows a pipeline's rules set aside: list them, say they are bad "
                                         "(they stay out) or real (the rule is removed, validated; they load)")
    p.add_argument("decision", choices=["list", "bad", "real"])
    p.add_argument("pipeline_id", nargs="?"); p.add_argument("rule_id", nargs="?")
    p.add_argument("--note", default="", help="real: why the values are real (required)")
    p = sub.add_parser("column", help="decide about a new column: load it (the agent proposes adding it; you "
                                      "approve) or ignore it (recorded in the contract; not raised again)")
    p.add_argument("incident_id"); p.add_argument("decision", choices=["load", "ignore"])
    p.add_argument("--table", action="append", default=[], metavar="PIPELINE",
                   help="load: the pipeline whose table gets the column (repeat for more); needed when several read the source")
    p = sub.add_parser("table", help="decide about a table that is not what its loads wrote: rebuild it from its "
                                     "sources (a normal load), or say the change was made on purpose (the next full "
                                     "load replaces it)")
    p.add_argument("incident_id"); p.add_argument("decision", choices=["rebuild", "meant"])
    p.add_argument("--note", default="")
    p = sub.add_parser("handled", help="what the system handled without a person (the feed), newest first")
    p.add_argument("--all", action="store_true", help="also what somebody has already looked at")
    p = sub.add_parser("ack", help="mark entries of the feed as seen by you")
    p.add_argument("keys", nargs="*", help="entry keys from `pa heal handled`"); p.add_argument("--all", action="store_true")
    p = sub.add_parser("treat", help="treat this differently: send something the system handled by itself back "
                                     "to the agent with your instruction")
    p.add_argument("incident_id"); p.add_argument("--text", required=True, help="what you want instead")
    a = ap.parse_args(argv)

    s = Settings.active(a.workspace)
    if a.data_root:
        s.data_root = a.data_root.resolve()
    if a.incidents_db:
        s.incidents_db = a.incidents_db.resolve()
    if a.cmd == "run-job":
        import json
        from .heal import run_heal
        ids = [i for i in a.incidents.split(",") if i]
        pq = json.loads(a.policy_quarantine) if a.policy_quarantine else None
        case, verdict = run_heal(s, ids, on_case=(lambda c: a.marker.write_text(c.proposal_id)) if a.marker else None,
                                 agent=not a.no_agent, policy_quarantine=pq,
                                 leave_out=json.loads(a.leave_out) if a.leave_out else None)
        tmp = a.result.with_suffix(".tmp")
        tmp.write_text(json.dumps({"proposal_id": case.proposal_id if case.root.exists() else None,
                                   "verdict": verdict}))
        tmp.replace(a.result)
        return 0
    if a.cmd == "heal":
        s.include_manifest = not a.no_manifest
        from .heal import run_heal
        case, verdict = run_heal(s, a.incident_id)
        s.lifecycle().manual_result([a.incident_id], case.proposal_id, verdict)
        return 0 if verdict in ("READY_FOR_APPROVAL", "TRIED_NOT_PROVEN", "ESCALATED", "NO_CHANGE_NEEDED") else 1
    if a.cmd == "heal-next":
        from .incidents import explain_pick, pick_next_incident
        print(explain_pick(s))
        pick = pick_next_incident(s)
        if a.dry_run or pick is None:
            return 0
        s.include_manifest = not a.no_manifest
        from .heal import run_heal
        case, verdict = run_heal(s, pick["incident_id"])
        s.lifecycle().manual_result([pick["incident_id"]], case.proposal_id, verdict)
        return 0 if verdict in ("READY_FOR_APPROVAL", "TRIED_NOT_PROVEN", "ESCALATED", "NO_CHANGE_NEEDED") else 1
    if a.cmd == "baseline":
        return baseline(s, a.pipelines, a.json)
    if a.cmd == "list":
        if a.open_incidents:
            from .incidents import open_incident_summary
            print_open_incidents(open_incident_summary(s))
        else:
            print_list(list_proposals(s))
    elif a.cmd == "show":
        root = proposal_dir(s, a.proposal_id)
        print((root / "proposal.md").read_text())
    elif a.cmd == "apply":
        named = [x for x in a.confirm_redefined.split(",") if x]
        via = _service(a)
        if via is not None:                 # the running service owns the state: the decision goes through it
            files = via.post("/internal/proposals/apply", {"proposal_id": a.proposal_id, "confirm_redefined": named,
                                                           "force_drift": a.force_drift, "unproven": a.unproven})["applied"]
        else:
            from pipeline_agent.dashboard.jobs import refuse_if_generating; refuse_if_generating(s.proposals_dir.parent / "jobs")  # noqa: E702 (dashboard job active)
            files = apply_proposal(s, a.proposal_id, a.force_drift, lifecycle=s.lifecycle(), confirm_redefined=named,
                                   unproven=a.unproven)
        print(f"applied {a.proposal_id}: " + ", ".join(files))
        print("incident -> applied; verification is queued (Airflow run, periods re-evaluated)"
              + ("" if via is not None else "; it runs when the service is up (`pa up`)"))
    elif a.cmd == "load-anyway":
        via = _service(a)
        if via is not None:
            print(via.post("/internal/incidents/load-anyway", {"incident_id": a.incident_id}).get("text") or "")
            return 0
        else:
            from .proposals import decision_record
            try:
                s.lifecycle().load_anyway(a.incident_id, decision_record("cli", s.actor))
            except (KeyError, ValueError) as ex:
                raise SystemExit(f"{ex}") from None
        print(f"{a.incident_id}: the hold is released; the next run of its pipeline loads. The incident stays open.")
    elif a.cmd in ("this", "confirm", "release", "resolve", "column", "table", "leave-out", "reopen"):
        action = {"this": "heal_this", "column": f"{getattr(a, 'decision', '')}_column",
                  "table": f"{getattr(a, 'decision', '')}_table", "leave-out": "leave_out"}.get(a.cmd, a.cmd)
        note = getattr(a, "note", "")
        via = _service(a)
        if via is not None:
            out = via.post("/internal/incidents/action", {"action": action, "incident_id": a.incident_id, "note": note,
                                                              "tables": getattr(a, "table", None) or [], "file": getattr(a, "file", ""),
                                                              "rows": getattr(a, "rows", "")})
        else:
            from ..service import incident_action
            if action in ("release", "ignore_column"):
                from pipeline_agent.dashboard.jobs import refuse_if_generating
                refuse_if_generating(s.proposals_dir.parent / "jobs")
            out = incident_action(s, s.lifecycle(), action, a.incident_id, note, "cli", tables=getattr(a, "table", []),
                                  file=getattr(a, "file", ""), rows=getattr(a, "rows", ""))
        print({"heal_this": f"{a.incident_id}: queued for healing ({len(out.get('heal_jobs') or [])} job(s)); "
                            f"status {out['status']}" + ("" if via is not None else "; it runs when the service is up"),
               "confirm": f"{a.incident_id}: confirmed bad; the rows stay set aside; resolved",
               "release": f"{a.incident_id}: released; rule(s) {', '.join(out.get('rules') or [])} removed from the "
                          f"contract of {out.get('pipeline_id')}; its next run loads the rows"
                          + (f" (run {out['run_id']} started)" if out.get("run_id") else ""),
               "load_column": f"{a.incident_id}: the agent will propose adding the column; you approve or reject the "
                              "proposal" + ("" if via is not None else " (it runs when the service is up)"),
               "ignore_column": f"{a.incident_id}: column {out.get('column')} is recorded in the contract of "
                                f"{out.get('pipeline_id')} as known and not loaded; it is not raised again",
               "rebuild_table": f"{a.incident_id}: {out.get('table')} is loaded again from its sources by "
                                f"{out.get('pipeline_id')}" + (f" (run {out['run_id']} started)" if out.get("run_id")
                                                               else " at its next run") + "; recorded with your name",
               "meant_table": f"{a.incident_id}: recorded as made on purpose by you; the next full load of "
                              f"{out.get('pipeline_id')} replaces the change with what its sources give",
               "leave_out": f"{a.incident_id}: leaving out {out.get('left_out')} of {out.get('file')} is being prepared and "
                            "tried; it waits for your approval when it is tested",
               "reopen": f"{a.incident_id}: open again; it waits for you",
               "resolve": f"{a.incident_id}: closed by you"}[action])
    elif a.cmd == "set-aside":
        from .. import setaside
        if a.decision == "list":
            rows = [r for r in setaside.now(s.warehouse_db) if not a.pipeline_id or r["pipeline_id"] == a.pipeline_id]
            for r in rows:
                rule = setaside.contract_rules(s.live_path("contracts/x.yaml").parent, r["pipeline_id"]).get(r["rule_id"]) or r
                print(f"{r['pipeline_id']:24} {r['rule_id']:34} {r['rows']:>7,} row(s)  {setaside.means(rule)}")
            if not rows:
                print("nothing is set aside")
            return 0
        if not a.pipeline_id or not a.rule_id:
            raise SystemExit("pa heal set-aside bad|real PIPELINE RULE [--note ...]")
        via = _service(a)
        if via is None:
            raise SystemExit("this needs the running service: pa up")
        out = via.post("/internal/set-aside", {"action": a.decision, "pipeline_id": a.pipeline_id,
                                               "rule_id": a.rule_id, "note": a.note})
        print(f"{a.pipeline_id} / {a.rule_id}: " + (
            "confirmed bad; the rows stay out of the table" if a.decision == "bad" else
            "released; the rule is removed and the rows load with the next run"
            + (f" (run {out['run_id']} started)" if out.get("run_id") else "")))
    elif a.cmd == "handled":
        from .. import feed
        items = feed.entries(s.incidents_db, s.warehouse_db)
        shown = items if a.all else feed.unacknowledged(items)
        print(feed.summary_line(items))
        for x in shown:
            where = " / ".join(v for v in (x["pipeline_id"], x["source_id"], str(x["period"] or "")) if v and v != "-")
            print(f"\n{x['title']}  [{x['kind']}]  {where}  {x['at']}\n  key: {x['key']}"
                  + ("" if not x["acknowledged"] else f"  (seen by {x['acknowledged']['by']})")
                  + f"\n  What was seen: {x['seen']}\n  Why nothing more was done: {x['why']}"
                    f"\n  What it means for the data: {x['effect']}")
    elif a.cmd == "ack":
        keys = ["*"] if a.all else a.keys
        if not keys:
            raise SystemExit("name the entries (keys from `pa heal handled`) or pass --all")
        via = _service(a)
        if via is not None:
            n = via.post("/internal/feed/ack", {"keys": keys})["acknowledged"]
        else:
            from .. import feed
            from .proposals import decision_record
            if "*" in keys:
                keys = [x["key"] for x in feed.unacknowledged(feed.entries(s.incidents_db, s.warehouse_db))]
            n = s.lifecycle().acknowledge(keys, decision_record("cli", s.actor))
        print(f"{n} entr{'y' if n == 1 else 'ies'} marked as seen by you")
    elif a.cmd == "treat":
        via = _service(a)
        if via is not None:
            out = via.post("/internal/feed/treat", {"incident_id": a.incident_id, "instruction": a.text})
        else:
            from .proposals import decision_record
            try:
                r = s.lifecycle().treat_differently(a.incident_id, a.text, decision_record("cli", s.actor))
            except KeyError:
                raise SystemExit(f"unknown incident {a.incident_id}") from None
            except ValueError as ex:
                raise SystemExit(str(ex)) from None
            out = {"heal_jobs": r["heal_jobs"]}
        print(f"{a.incident_id}: sent back with your instruction ({len(out.get('heal_jobs') or [])} job(s) queued"
              + (")" if via is not None else "; it runs when the service is up)") + ". Only you close it from now on.")
    elif a.cmd == "report":
        via = _service(a)
        body = {"pipeline_id": a.pipeline, "source_id": a.source, "period": a.period, "text": a.text}
        if via is not None:
            out = via.post("/internal/incidents/report", body)
        else:
            from .proposals import decision_record
            try:
                iid = s.lifecycle().report(a.pipeline, a.source, a.period, a.text, decided=decision_record("cli", s.actor))
            except ValueError as ex:
                raise SystemExit(str(ex)) from None
            out = {"incident_id": iid, "status": s.lifecycle().store.incident(iid)["status"]}
        print(f"{out['incident_id']}: reported ({out['status']}). The system diagnoses and recommends; only a person "
              f"closes it: pa heal resolve {out['incident_id']}")
    elif a.cmd == "reject":
        via = _service(a)
        if via is not None:
            dest = via.post("/internal/proposals/reject", {"proposal_id": a.proposal_id, "reason": a.reason})["archived"]
        else:
            dest = reject_proposal(s, a.proposal_id, a.reason, lifecycle=s.lifecycle())
        print(f"archived to {dest}\nthe incident stays open and is marked as needing a human")
    return 0


def _service(a):
    """A client of the running service of this workspace, or None when it is down (or when the
    command was pointed at another incident store by hand)."""
    from .. import workspace as W
    from ..internal_api import ApiError, Client
    from ..service import service_state
    if a.incidents_db or a.data_root:
        return None
    ws = W.resolve_or_none(a.workspace)
    if ws is None or not service_state(ws):
        return None
    try:
        c = Client.for_workspace(ws)
        c.get("/internal/status")
        return _Refusing(c)
    except ApiError:
        return None


class _Refusing:
    """Turns the service's refusal (HTTP 409) into the same exit a direct call gives."""

    def __init__(self, client):
        self.c = client

    def post(self, path, body):
        from ..internal_api import ApiError
        try:
            return self.c.post(path, body)
        except ApiError as e:
            raise SystemExit(str(e)) from None


def baseline(s: Settings, pids: list, out: Path | None) -> int:
    """Run each pipeline's live files on the live data (scratch warehouse) and print every check."""
    import json
    import tempfile

    from .case import is_runtime
    from .checks import run_pipeline
    contracts = s.contracts_dir or s.repo_root / "manifests"
    pids = pids or sorted(p.stem for p in Path(contracts).glob("*.yaml"))
    doc, bad = {}, 0
    with tempfile.TemporaryDirectory(prefix="pa_baseline_") as tmp:
        for pid in pids:
            if not is_runtime(s, pid):
                print(f"{pid}: not a runtime contract; skipped")
                continue
            res = run_pipeline(s, Path(s.repo_root), pid, ["extract", "transform", "validate", "load"],
                               s.data_root, Path(tmp) / pid, "baseline")
            r = res["results"]
            checks = [k for k in r if k.startswith("validate:")]
            failed = [k for k in r if r[k] != "pass"]
            bad += bool(failed)
            doc[pid] = {"results": r, "errors": res.get("errors"), "checks": len(checks),
                        "passed": sum(r[k] == "pass" for k in checks)}
            print(f"\n{pid}: {doc[pid]['passed']}/{len(checks)} checks pass"
                  + (f"   ERRORS {res['errors']}" if res.get("errors") else ""))
            for k, v in r.items():
                print(f"  {v.upper():<7} {k}")
    print(f"\n{len(doc)} pipeline(s); {sum(d['checks'] for d in doc.values())} checks; "
          f"{bad} pipeline(s) with a failing phase or check")
    if out:
        Path(out).write_text(json.dumps(doc, indent=1))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
