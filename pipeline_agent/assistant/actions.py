"""What the assistant may PROPOSE (brief X2, stage 3): a fixed list. A proposal is checked here before
it is shown as a card (every id and name must exist, every choice must be one the page offers), and
again when the person presses Confirm; only then does it run, through the function the page itself
uses, with the channel "assistant" so every record says how it was done.

Never through the assistant (``NEVER``): approving or rejecting a healing proposal, "Ignore it" or
"Load it" for a new column, removing a pipeline or a rule, storage, secrets, switching workspace.
For those the card is a link to the page, and nothing runs."""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

import re
from urllib.parse import quote, urlencode

ID_RE = re.compile(r"^[a-z][a-z0-9_]{1,47}$")

ACTIONS = {
    "build_pipeline": "Build a pipeline (opens the New pipeline review, filled in; you press Generate)",
    "close_incident": "Close a finding with a note",
    "send_back": "Send a finding back with an instruction",
    "mark_seen": "Mark what the system handled as seen",
    "add_business_rule": "Add a business rule",
    "change_treatment": "Change how one kind of finding is treated",
    "close_rule_alerts": "Close a business rule's open alerts",
    "run_pipeline": "Run a pipeline now",
    "make_dashboard": "Make or change a dashboard (opens the request, filled in; you send it, and you accept the draft)",
}
OPENS_A_PAGE = ("build_pipeline", "make_dashboard")     # confirming opens a page filled in; nothing runs

NEVER = {
    "approve_proposal": ("Approving a proposed change is yours to do on its review page.", "/proposals"),
    "reject_proposal": ("Rejecting a proposed change is yours to do on its review page.", "/proposals"),
    "ignore_column": ("Whether to ignore a new column is decided on its page.", "/activity?show=needs"),
    "load_column": ("Whether to load a new column is decided on its page.", "/activity?show=needs"),
    "remove_pipeline": ("A pipeline is removed on its own page.", "/pipelines"),
    "remove_rule": ("A business rule is removed on the Business rules page.", "/rules?tab=business"),
    "storage": ("Storage is changed in Settings.", "/settings"),
    "secrets": ("Passwords and keys are set with `pa secrets`, never here.", "/settings"),
    "switch_workspace": ("Switching workspace is done from the workspace menu.", "/workspaces/add"),
    "accept_dashboard": ("A dashboard draft is accepted on its own page.", "/dashboards"),
    "discard_dashboard": ("A dashboard draft is discarded on its own page.", "/dashboards"),
    "remove_dashboard": ("A dashboard is removed on the Dashboards page.", "/dashboards"),
}


class Refused(ValueError):
    """A proposal that cannot be shown: why, in plain words."""


def _s(args: dict, k: str, limit: int = 2000) -> str:
    v = args.get(k)
    return re.sub(r"\s+", " ", str(v if v is not None else "")).strip()[:limit]


def check(w, kind: str, args: dict, jobs=None) -> dict:
    """The card for a proposal: {"kind", "args" (cleaned), "title", "what": [(label, text)], "confirm",
    "link" (for build_pipeline: the page that opens), "done"}. Raises Refused when it does not hold."""
    if kind in NEVER:
        raise Refused(NEVER[kind][0])
    if kind not in ACTIONS:
        raise Refused(f"“{kind}” is not something the assistant can prepare.")
    args = dict(args or {})
    if kind == "build_pipeline":
        from ..profiling.catalog import build_catalog
        cat = {s["key"]: s for s in build_catalog(w.ws.data_root, w.paths.manifests, w.ws.restricted_files)}
        src = [s for s in (args.get("sources") or []) if isinstance(s, str)]
        unknown = [s for s in src if s not in cat]
        src = [s for s in src if s in cat]
        if not src:
            raise Refused("None of the named sources exists" + (f": {', '.join(unknown)}" if unknown else "") + ".")
        pid = _s(args, "pipeline_id", 48)
        if not ID_RE.match(pid):
            raise Refused(f"“{pid}” cannot be a pipeline name: lower-case letters, digits and _ only.")
        if any(p["pipeline_id"] == pid for p in w.pipelines):
            raise Refused(f"There is already a pipeline called {pid}.")
        prompt = _s(args, "prompt", 4000)
        if len(prompt) < 10:
            raise Refused("Say in a sentence what the table should hold.")
        q = urlencode([("source", s) for s in src] + [("pipeline_id", pid), ("prompt", prompt), ("from", "assistant")])
        return {"kind": kind, "args": {"sources": src, "pipeline_id": pid, "prompt": prompt},
                "title": "Build a pipeline", "what": [("Sources", ", ".join(src)), ("Table", pid), ("What it holds", prompt)]
                + ([("Left out", "unknown: " + ", ".join(unknown))] if unknown else []),
                "confirm": "Open the review", "link": f"/new?{q}",
                "done": "Opened for you to review · you press Generate"}
    if kind == "make_dashboard":
        from ..dashboards import agent as DA
        from ..dashboards import definition as DD
        request = _s(args, "request", 600)
        why = DA.check_request(request)
        if why:
            raise Refused(why)
        change = _s(args, "dashboard_id", 60)
        q = [("q", request)]
        what = [("You ask", request)]
        link = ""
        if change:                       # a change goes to the dashboard's own Change box (agent.request_change)
            doc = DD.load(w.root, change)
            if doc is None or doc.get("status") not in ("live", "draft"):
                raise Refused(f"There is no dashboard {change}.")
            what.append(("Changes", (doc.get("title") or change) + (" (a draft)" if doc.get("status") == "draft" else "")))
            link = (f"/dashboards/{change}?{urlencode([('change', '1')] + q)}#change" if doc.get("status") == "draft"
                    else f"/dashboards/ask?{urlencode(q + [('change', change)])}")
        return {"kind": kind, "args": {"request": request, "dashboard_id": change},
                "title": "Change a dashboard" if change else "Make a dashboard",
                "what": what + [("What happens", "The request opens, filled in. You send it; the draft is shown to you, "
                                                 "and nothing appears in Grafana until you accept it")],
                "confirm": "Open the request", "link": link or f"/dashboards/ask?{urlencode(q)}",
                "done": "Opened for you · you send it, and you accept the draft"}
    if kind in ("close_incident", "send_back"):
        from ..dashboard.ui.acts import owned_of
        from ..lifecycle import person_can
        iid = _s(args, "incident_id", 40)
        inc = next((x for x in w.incidents if x["incident_id"] == iid), None)
        if inc is None:
            raise Refused(f"There is no finding {iid}.")
        can = person_can(inc, owned_of(w, iid))
        from .. import plain as P
        what = P.name(inc.get("check_id") or "")
        where = w.table_name(w.pipeline_table(inc.get("pipeline_id") or ""))
        if kind == "close_incident":
            if can["close"]:
                raise Refused(f"This finding cannot be closed with a note: {can['close']}.")
            note = _s(args, "note", 1000)
            if not note:
                raise Refused("Closing needs a note saying why.")
            return {"kind": kind, "args": {"incident_id": iid, "note": note}, "title": "Close a finding with a note",
                    "what": [("Finding", f"{what} · {where}"), ("Note", note), ("Changes", "Nothing in the data")],
                    "confirm": "Close it", "link": f"/evidence/{quote(iid)}",
                    "done": "Closed by you through the assistant · in the decision record"}
        if can["send_back"]:
            raise Refused(f"This finding cannot be sent back: {can['send_back']}.")
        ins = _s(args, "instruction", 1000)
        if not ins:
            raise Refused("Sending back needs an instruction.")
        return {"kind": kind, "args": {"incident_id": iid, "instruction": ins}, "title": "Send a finding back",
                "what": [("Finding", f"{what} · {where}"), ("Instruction", ins)], "confirm": "Send it back",
                "link": f"/evidence/{quote(iid)}", "done": "Sent back by you through the assistant · in the decision record"}
    if kind == "mark_seen":
        keys = [k for k in (args.get("keys") or []) if isinstance(k, str)]
        known = {x["key"]: x for x in w.feed if not x.get("acknowledged")}
        keys = [k for k in keys if k in known]
        if not keys:
            raise Refused("None of those entries is waiting to be seen.")
        return {"kind": kind, "args": {"keys": keys}, "title": "Mark as seen",
                "what": [("Entries", "; ".join(str(known[k].get("title") or k) for k in keys[:5])
                          + (f" and {len(keys) - 5} more" if len(keys) > 5 else ""))],
                "confirm": f"Mark {len(keys)} as seen", "link": "/activity?show=handled",
                "done": "Marked as seen by you through the assistant · in the decision record"}
    if kind == "add_business_rule":
        from .. import business as B
        from .. import clock as CK
        rule = args.get("rule") if isinstance(args.get("rule"), dict) else None
        if not rule:
            raise Refused("A business rule needs its parts (id, name, kind, table, column, message).")
        if any(r["id"] == rule.get("id") for r in B.load(w.root)["rules"]):
            raise Refused(f"There is already a rule {rule.get('id')}; changing a rule is done on its page.")
        try:
            B.check_shape(rule)
            got = B.validate(rule, w.paths.warehouse, CK.load(w.root).now())
        except (B.RuleError, ValueError, KeyError, TypeError) as ex:
            raise Refused(f"The rule does not hold: {ex}") from None
        return {"kind": kind, "args": {"rule": rule}, "title": "Add a business rule",
                "what": [("Name", str(rule.get("name"))), ("Alert when", B.describe(got["rule"])),
                         ("How you are told", B.TREATMENT_LABEL.get(rule.get("treatment") or "record", "")),
                         ("In the data now", f"{_count(got.get('rows', 0), 'row')} in {_count(got.get('groups', 0), 'alert')}")],
                "confirm": "Add the rule", "link": "/rules?tab=business",
                "done": "Added by you through the assistant · in the decision record"}
    if kind == "change_treatment":
        from ..dashboard.ui import governancepage as G
        rows = {r["kind"]: r for r in G.rules(w)["rows"]}
        k, t = _s(args, "kind", 80), _s(args, "treatment", 40)
        r = rows.get(k)
        if r is None:
            raise Refused(f"There is no kind of finding {k}.")
        if t not in r["choices"]:
            raise Refused(f"“{t}” is not a choice for {r['name']} (one of {', '.join(r['choices'])}).")
        if t == r["treatment"]:
            raise Refused(f"{r['name']} is already treated that way.")
        return {"kind": kind, "args": {"kind": k, "treatment": t}, "title": "Change how a kind of finding is treated",
                "what": [("Kind", r["name"]), ("Now", G._label(r["treatment"])), ("Becomes", G._label(t))],
                "confirm": "Change it", "link": "/rules", "done": "Changed by you through the assistant · in the decision record"}
    if kind == "close_rule_alerts":
        from .. import business as B
        rid = _s(args, "rule_id", 60)
        rules = {r["id"]: r for r in B.load(w.root)["rules"]}
        if rid not in rules:
            raise Refused(f"There is no business rule {rid}.")
        n = len(B.alerts(w.paths.incidents, status="open", rule_id=rid, limit=10 ** 7))
        if not n:
            raise Refused(f"“{rules[rid]['name']}” has no open alert.")
        note = _s(args, "note", 1000)
        return {"kind": kind, "args": {"rule_id": rid, "note": note}, "title": "Close a rule's open alerts",
                "what": [("Rule", rules[rid]["name"]), ("Open alerts", B.of_all(n, B.beyond(w.paths.incidents).get(rid, 0))), ("Note", note or "none"),
                         ("Changes", "Nothing in the data")],
                "confirm": f"Close {_count(n + B.beyond(w.paths.incidents).get(rid, 0), 'alert')}", "link": f"/rules?tab=business&s=alerts&rule={quote(rid)}",
                "done": "Closed by you through the assistant · in the decision record"}
    # run_pipeline
    pid = _s(args, "pipeline_id", 48)
    if not any(p["pipeline_id"] == pid for p in w.pipelines):
        raise Refused(f"There is no pipeline {pid}.")
    return {"kind": kind, "args": {"pipeline_id": pid}, "title": "Run a pipeline now",
            "what": [("Pipeline", pid), ("Table", w.table_name(w.pipeline_table(pid))),
                     ("What happens", "Its schedule is switched on and one run starts now, through Airflow")],
            "confirm": "Run it now", "link": f"/pipeline/{quote(pid)}",
            "done": "Started by you through the assistant · in the decision record"}


def run(card: dict, service=None, jobs=None, root=None, warehouse=None, actor: str = "") -> str:
    """Do a confirmed card through the page's own function. Returns what was done, in words.
    Raises Refused (or the page function's own error) when it cannot be done."""
    from ..healing.proposals import decision_record
    kind, a = card["kind"], card["args"]
    if kind == "build_pipeline":
        return "The New pipeline review opens, filled in. Nothing is built until you press Generate."
    if kind == "make_dashboard":
        return "The request opens, filled in. Nothing is drafted until you send it, and nothing is shown until you accept."
    if kind in ("close_incident", "send_back", "mark_seen", "close_rule_alerts") and service is None:
        raise Refused("This needs the running service (`pa up`).")
    if kind == "close_incident":
        service.incident_action("close", a["incident_id"], a["note"], channel="assistant")
        return "Closed with your note; nothing in the data was changed."
    if kind == "send_back":
        service.treat_differently(a["incident_id"], a["instruction"], channel="assistant")
        return "Sent back with your instruction; the system is looking at it again."
    if kind == "mark_seen":
        n = service.acknowledge(a["keys"], channel="assistant")["acknowledged"]
        return f"{n} marked as seen."
    if kind == "close_rule_alerts":
        n = service.close_business_alerts([], a["rule_id"], a["note"], "assistant")
        return f"{_count(n, 'alert')} closed; nothing in the data was changed."
    decided = decision_record("assistant", actor or "unknown")
    if kind == "add_business_rule":
        from .. import business as B
        from .. import clock as CK
        out = B.add_or_ask(root, a["rule"], warehouse, CK.load(root).now(), decided)
        if out["asked"]:
            return (f"Not switched on yet: in the data now it would raise {_count(out['groups'], 'alert')}. On Rules, under Business "
                    "rules, you switch it on or leave it out.")
        if service is not None:
            service.business_tick(force=True)
        return f"Rule added; in the data now it matches {_count(out['rows'], 'row')} in {_count(out['groups'], 'alert')}."
    if kind == "change_treatment":
        from .. import treatment as T
        from pathlib import Path
        T.set_treatment(root, a["kind"], a["treatment"], decided, contracts_dir=Path(root) / "contracts")
        return "Changed: " + T.describe(a["kind"], a["treatment"]) + "."
    if kind == "run_pipeline":
        if jobs is None:
            raise Refused("Running a pipeline needs the dashboard's job runner.")
        job_id = jobs.submit_orchestrate(a["pipeline_id"])
        return f"A run started (job {job_id})."
    raise Refused(f"“{kind}” cannot be done.")
