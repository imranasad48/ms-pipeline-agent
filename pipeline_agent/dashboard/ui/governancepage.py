"""Governance: the rules the system follows (the treatment policy, in plain words, changeable
here through the policy's own code), the record of who decided what, what the system can never
do (each statement names the code that enforces it), who approves, and the versions."""
from __future__ import annotations

import csv
import io
from html import escape as e

from ... import plain as P
from ... import treatment as T
from . import frame as U
from . import model as M
from . import words as W

RECORD_SHOWN = 40

# What the system can never do. Each is true of the code as it is, and says where it is enforced
# (shown in the engineer view). A statement the code does not enforce does not belong here.
NEVER = (
    ("Install a change to how a table is built without a decision of yours",
     "A change is installed only when you approve it, or by a rule you set yourself under “Your rules” "
     "(setting rows aside).",
     "healing/proposals.py apply_proposal is the only code that copies a proposed change over the live files. It is "
     "called by a person's approve (dashboard/server.py, the pa heal apply command) and, for setting rows aside under "
     "the treatment policy, by lifecycle.py with the policy setter recorded as the one who decided."),
    ("Install a fix it has not first proven in the test area",
     "A fix can only be approved after it passed every check on a copy of the data, away from your live tables.",
     "healing/proposals.py apply_proposal refuses every proposal whose verdict is not “ready for approval”; that "
     "verdict is given only by healing/verdict.py decide, from the test loads."),
    ("Count a check the fix itself rewrote as proof that the fix works",
     "If a fix changes a check, that check is not evidence, and you are asked to confirm each such check by name.",
     "healing/verdict.py decide (non_evidence) and the second confirmation in healing/proposals.py apply_proposal."),
    ("Use AI to decide whether something is wrong",
     "Fixed rules decide that. AI is used only afterwards, to explain what was found and to propose a change.",
     "The detection code (pipeline_agent/detection/) calls no model: its checks are fixed rules with thresholds from "
     "the contracts and from values learned from history."),
    ("Change your data because of something that happened in the business",
     "A business alert tells you. It never changes a table.",
     "business.py evaluates its rules through runtime.storage.read, which opens the tables for reading only."),
    ("Throw away rows it sets aside",
     "Rows kept out of a table are kept, with the reason, until you say they are bad or real.",
     "runtime/metadata.py keeps every row set aside, with its original content; lifecycle.py confirm_contained and "
     "release_contained are the only ways out, and both need a person."),
)


def _label(t: str) -> str:
    s = T.LABEL[t]
    return s[:1].upper() + s[1:]


def rules(w: M.World) -> dict:
    """The treatment policy for the page: {"policy", "rows", "error"}."""
    from ..policy import informational, policy_summary
    s = policy_summary(w.root)
    return {"policy": s["policy"], "rows": s["policy"].table(informational(w.paths)), "error": s.get("error"),
            "history": s.get("history") or []}


def record(w: M.World) -> list:
    """The decision record, newest first: [{at, what, decision, who}]."""
    out = []
    for r in w.d.get("audit") or []:
        table = w.table_name(w.pipeline_table(r.get("pipeline_id") or ""))
        status = r.get("status")
        decision = {"APPLIED": "Approved", "REJECTED": "Rejected", "READY_FOR_APPROVAL": "Waiting"}.get(status)
        if decision is None:
            continue                                  # not something a person decided or is asked to decide
        waiting = decision == "Waiting"
        out.append({"at": r.get("created_at") if waiting else r.get("decided_at"),
                    "what": f"Proposed change to {table}, after this was seen: {P.name(r.get('check_id') or '').lower()}",
                    "decision": decision, "who": "" if waiting else str(r.get("decided_by") or "")})
    for h in T.history(w.root):
        out.append({"at": h.get("at"), "what": "Rule changed: " + W.scrub(str(h.get("change") or "")),
                    "decision": "Changed", "who": str(h.get("by") or "")})
    try:
        from ... import notify_settings as NS
        for h in NS.history(w.root):
            out.append({"at": h.get("at"), "what": "Setting changed: " + str(h.get("change") or ""),
                        "decision": "Changed", "who": str(h.get("by") or "")})
    except Exception:                                                  # noqa: BLE001
        pass
    try:
        from ...setup import session as SS
        for h in SS.history(w.root):
            if h.get("kind") == "applied":
                continue                              # the setting's own log tells it
            value = h.get("value")
            said = value if isinstance(value, str) else "; ".join(str(x) for x in value) if isinstance(value, list) else ""
            out.append({"at": h.get("at"), "what": "Setup, " + str(h.get("step") or "").lower() + ": " + str(h.get("what") or "")
                        + (f": {W.scrub(said)[:300]}" if said else ""),
                        "decision": "Confirmed" if h.get("kind") == "confirmation" else "Answered", "who": str(h.get("by") or "")})
    except Exception:                                                  # noqa: BLE001
        pass
    out = [x for x in out if W.parse_time(x["at"]) is not None]
    out.sort(key=lambda x: W.parse_time(x["at"]), reverse=True)
    return out


def record_csv(w: M.World) -> str:
    buf = io.StringIO()
    wr = csv.writer(buf)
    wr.writerow(["when", "what", "decision", "who"])
    for x in record(w):
        wr.writerow([W.parse_time(x["at"]).isoformat(timespec="seconds"), x["what"], x["decision"], x["who"]])
    return buf.getvalue()


def render(w: M.World, eng: bool, flash: str = "", flash_error: bool = False) -> str:
    back = "/governance"
    g = rules(w)
    pol = g["policy"]
    rows = []
    for r in g["rows"]:
        opts = "".join(f'<option value="{e(t)}"{" selected" if t == r["treatment"] else ""}>{e(_label(t))}</option>'
                       for t in r["choices"])
        change = U.ask("Change", f'What should happen when this is found: <b>{e(r["name"].lower())}</b>?', "/policy/set",
                       {"kind": r["kind"]}, back, "Save this rule",
                       extra=f'<label class="pick">The system will<select name="treatment">{opts}</select></label>')
        rows.append([U.Raw(f'{e(r["name"])}<div class="note" style="font-weight:400">{e(r["seen"])}</div>'),
                     _label(r["treatment"]), (pol.changed_by or "You") if r["set"] else "Default", U.Raw(change)])
    means = "".join(f'<p><b>{e(_label(t))}.</b> {e(T.MEANS[t].replace("“Handled automatically”", "“What the system did”"))}</p>'
                    for t in T.TREATMENTS)
    exceptions = ""
    if pol.overrides:
        ex = []
        for o in pol.overrides:
            where = " and ".join(x for x in (w.source_name(o["source"]) if o.get("source") else "",
                                             f'the column {o["column"]}' if o.get("column") else "") if x)
            ex.append([f'{P.KINDS[o["kind"]][0]}, in {where}', _label(o["treatment"]),
                       U.Raw(U.post_button("/policy/unset", "Remove", {"kind": o["kind"], "source": o.get("source", ""),
                                                                      "column": o.get("column", "")}, back, small=True))])
        exceptions = '<div class="cap">Exceptions for one source or one column</div>' + U.table(
            ["When this happens", "The system will", ""], ex, widths=("46%", "40%", "14%"))
    rows_form = ('<div class="cap">Rows that are set aside</div><form method="post" action="/policy/rows" class="inlineform">'
                 f'<input type="hidden" name="back" value="{back}"><label>Tell me when one load sets aside this many rows or '
                 f'more by one rule <input type="text" name="rows" inputmode="numeric" value="{pol.quarantine_notify_rows}" '
                 'style="width:90px"></label><button class="btn small" type="submit">Save</button></form>'
                 '<div class="note">You are also told the first time a rule sets rows aside.</div>')
    biz = int((w.business or {}).get("rules") or 0)
    rules_card = U.card(
        "Your rules",
        (f'<p class="flash err">The rules file cannot be read, so the defaults apply until it is fixed: {e(W.scrub(g["error"]))}</p>'
         if g["error"] else "")
        + U.table(["When this happens", "The system will", "Set by", ""], rows, widths=("38%", "34%", "14%", "14%"))
        + '<p class="note">A load that fails, or a table that is missing, is not in this list: you are always told about '
          "those at once.</p>"
        + f'<p class="note">Things that happen in the business ({W.count(biz, "business rule")} set up): the system tells '
          "you. It never changes the data.</p>"
        + f'<details><summary>What each choice means</summary>{means}</details>' + exceptions + rows_form
        + U.for_engineers('<p>The policy file, exceptions for one source or column, and every version: '
                          '<a href="/policy">Treatment policy</a> &middot; <a href="/business">business rules</a>.</p>', eng),
        lead="How each kind of finding is treated. You set these; the system follows them.", hid="rules")

    rec = record(w)
    tone = {"Approved": "good", "Rejected": "warn", "Waiting": "warn", "Changed": "info"}
    rec_rows = [{"head": 1, "cells": [W.when(x["at"], w.now), x["what"], (x["decision"], tone.get(x["decision"], "")), x["who"]]}
                for x in rec[:RECORD_SHOWN]]
    record_card = U.card(
        "Decision record",
        U.table(["When", "What", "Decision", "Who"], rec_rows, empty="No decision has been made yet.",
                widths=("18%", "50%", "14%", "18%"))
        + (f'<p class="note">The newest {RECORD_SHOWN} of {len(rec)} are shown; the export holds all of them.</p>'
           if len(rec) > RECORD_SHOWN else "")
        + U.for_engineers('<p>Every proposal with its diagnosis, change and test result: <a href="/governance/audit">'
                          'Governance audit</a> &middot; <a href="/proposals">proposals</a>.</p>', eng),
        lead="Every approval, rejection and rule change, newest first.",
        link=("/governance/record.csv", "Export the record") if rec else None, hid="record")

    never = "".join(f'<li><b>{e(a)}.</b> {e(b)}' + (f'<div class="note"><i>Enforced in:</i> {e(c)}</div>' if eng else "")
                    + "</li>" for a, b, c in NEVER)
    never_card = U.card("What the system can never do", f'<ul class="plain">{never}</ul>', hid="never")

    owner = (w.ws.cfg.get("user") if w.ws is not None else None) or "The person at this computer"
    who_card = U.card("Who can approve", f'<div class="line">{e(str(owner))} <span class="quiet">Owner</span></div>'
                      '<p class="note">There is no sign-in yet: whoever opens these pages on this computer decides under '
                      "this name. Adding people is not available yet.</p>", size="small")
    versions = "".join(f'<div class="line">{e(t["name"])} <span class="quiet">version {e(str(t.get("version") or 1))}</span></div>'
                       for t in w.tables)
    ver_card = U.card("Versions", f'<div class="line">Your rules <span class="quiet">version {pol.version}</span></div>'
                      + f'<details><summary>The version of each table’s definition</summary>{versions}</details>'
                      '<p class="note">Every approved change raises the version and stays in the record. A change is '
                      "undone by a new proposal, not from this page.</p>", size="small")
    body = (U.heading("Governance", "The rules the system follows, and a record of who decided what.")
            + f'<div class="cols"><div class="main">{rules_card}{record_card}</div>'
              f'<aside class="side">{never_card}{who_card}{ver_card}</aside></div>')
    return U.page("Governance", "governance", body, eng, "/governance", flash, flash_error, w.now)
