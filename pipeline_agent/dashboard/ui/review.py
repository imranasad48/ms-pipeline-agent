"""Two pages a decision leads to: the review of a proposed change (what was seen, what would
change, how it was tested, approve or reject) and the evidence of one finding. Both say what the
technical pages say, in plain words; the approve and reject buttons send the same forms."""
from __future__ import annotations

import re
from html import escape as e
from pathlib import Path
from urllib.parse import quote

from ... import feed as F
from ... import plain as P
from ...state import read_only
from ..data import first_seen, seen_at
from ..layout import diff_files, diff_html, markdown_to_html
from . import change as C
from . import frame as U
from . import model as M
from . import words as W


TRIED = "TRIED_NOT_PROVEN"
OBJECTION = "<b>There is an objection to this change.</b> It is recorded that you approved it all the same. "


def typed() -> str:
    from ...healing.tried import TYPED
    return (f'<label class="tick">Type <b>{TYPED}</b> to go on: <input type="text" name="unproven" required autocomplete="off" '
            f'placeholder="{TYPED}"></label>')


def _md(text: str) -> str:
    return markdown_to_html(W.scrub(text)) if text else ""


def review_facts(w: M.World, proposal_id: str, n: dict | None = None) -> dict | None:
    """What a change's review page says, worked out once for the page AND the assistant's read-only
    ``review`` tool (brief X3, 1.3): what was seen, what would change, how it was tested, and the
    comparison with the table in use. None when the change is not waiting for a decision."""
    n = n or next((x for x in w.needs if x.get("proposal") and x["proposal"]["proposal_id"] == proposal_id), None)
    if n is None:
        return None
    r, inc = n["proposal"], n["incident"]
    pid = r["pipeline_id"]
    table = w.table_name(w.pipeline_table(pid))
    tried = r.get("status") == TRIED
    contain = n["kind"] == "set_aside_proposal" or (tried and str(r.get("decision") or "").startswith("CONTAIN"))
    pending = str(r.get("decision") or "") == "CONTAIN_PENDING"
    files = list(dict.fromkeys(re.sub(r"^(?:live|staged)/", "", f) for f in diff_files(r.get("diff") or "")))
    from ..render import redefined_names
    red = r.get("redefined") or {}
    from ...healing import consequences as CQ
    from ...healing import reviewer as RV
    rec = C.records(w.paths, w.ws, proposal_id)
    desc = {str(c.get("id")): str(c.get("description") or "") for c in (w.contracts.get(pid) or {}).get("checks") or []
            if isinstance(c, dict) and c.get("description")}
    period = inc.get("period") if P.has_period(inc.get("period")) else None
    names = w.tables_by_pipeline()
    dec = C.decision(w.paths, w.ws, proposal_id)
    return {"tried": tried, "objections": C.refused(rec["validation"] or {}, w.source_name, desc, names) if tried else [],
            "decisions": C.decide(dec, names), "warnings": C.warned(dec, names), "tables": C.all_compared(rec["compare"], table, names),
            "costs": CQ.words(rec["consequences"] or {}, lambda t: w.table_name(t), w.source_name), "counted": bool(rec["consequences"]),
            "look": RV.words(rec["second_look"] or {}),
            "proposal": r, "incident": inc, "pipeline_id": pid, "table": table, "contain": contain, "pending": pending,
            "files": files, "redefined": red, "need": redefined_names(red), "records": rec,
            "seen": P.seen(inc, w.names), "found_in": w.where(inc), "period": period, "seen_when": seen_line(inc, w.now),
            "purpose": C.purpose(inc, contain, pending, C.changed_tables(files, table, names.get)), "changes": C.parts(files, table, names.get),
            "rewrites": C.rewritten(red, table, w.source_name, desc, names.get),
            "tested": C.tested(rec["validation"], rec["trial"], w.source_name, desc, rec["full_load_failed"], names),
            "compared": C.compared(rec["compare"], table)}


def render_review(w: M.World, proposal_id: str, eng: bool, generating: dict | None = None) -> str | None:
    n = next((x for x in w.needs if x.get("proposal") and x["proposal"]["proposal_id"] == proposal_id), None)
    if n is None:
        row = next((r for r in w.d.get("audit") or [] if r["proposal_id"] == proposal_id), None)
        if row is None:
            return None
        said = {"APPLIED": "approved", "REJECTED": "rejected"}.get(row.get("status"), "no longer waiting")
        from ...healing import approving as APR
        why = APR.refusal(proposal_id)
        body = (U.heading("This change is no longer waiting", f"It was {said}"
                          + (f" by {row['decided_by']}" if row.get("human_decision") else "") + ".")
                + (U.card("Your approval was not carried out", f"<p data-refused>{e(W.scrub(why))}</p>") if why else "")
                + U.card("Nothing to decide", '<p class="empty">You can find it in the decision record under '
                         '<a href="/governance#record">Governance</a>.</p>'))
        return U.page("Review", "home", body, eng, f"/review/{quote(proposal_id)}", now=w.now, refresh=True,
                  crumb=[("Proposals", "/proposals")] if eng else [("Home", "/")])
    f = review_facts(w, proposal_id, n)
    r, inc, pid, table, contain, pending = f["proposal"], f["incident"], f["pipeline_id"], f["table"], f["contain"], f["pending"]
    files, red, need, rec, rewrites = f["files"], f["redefined"], f["need"], f["records"], f["rewrites"]
    from ..render import redefined_card
    from .home import need_actions
    back = "/"

    def sentences(lines, cls=""):
        return "".join(f'<p{f" class={cls}" if cls else ""}>{e(x)}</p>' for x in lines)

    period = inc.get("period") if P.has_period(inc.get("period")) else None
    seen = U.card("What was seen", f"<p>{e(P.seen(inc, w.names))}</p>"
                  + f'<p class="sm-note">Found in {e(w.where(inc))}' + (f", for {e(str(period))}" if period else "") + ". "
                  + e(seen_line(inc, w.now)) + "</p>"
                  + (f'<p><b>What the system found:</b> {e(found)}</p>' if (found := w.diagnosis_of(r["proposal_id"])) else "")
                  + (f'<details data-diagnosis><summary>Everything the system wrote about it</summary><div class="md">'
                     f'{_md(r.get("diagnosis"))}</div></details>' if r.get("diagnosis") else ""))
    warn = "" if not f["warnings"] else U.card(
        "Before you decide: what the system warns about", "<ul class=plain>" + "".join(f"<li>{e(x)}</li>" for x in f["warnings"]) + "</ul>",
        lead="Written by the system about its own change. No check can judge these points for you.")
    ask = "" if not f["decisions"] else U.card(
        "What only you can decide", "<ul class=plain>" + "".join(f"<li>{e(x)}</li>" for x in f["decisions"]) + "</ul>",
        lead="Written by the system. Answer with your approval, or send it back with your own words.")
    against = "" if not f["tried"] else U.card(
        "Tried: what speaks against it", "<ul class=plain data-objections>" + "".join(f"<li>{e(x)}</li>" for x in f["objections"]) + "</ul>"
        "<p>With this change all the files load and every check of the tables passes. The point above is what the test could not settle. "
        "Look at what the change does to your tables before you decide.</p>")
    from ...healing import refused as RF
    v_before = ((f["records"]["validation"] or {}).get("refused_before")) or None
    before = "" if not v_before else U.card("You have seen this change before", f"<p data-refused-before>{e(RF.words(v_before))}</p>")
    costs = f["costs"]
    first = "" if not costs["first"] else U.card("Read this first", f'<p data-first><b>{e(costs["first"])}</b></p>')
    does = U.card("What it does to your tables",
                  (("<ul class=plain data-costs>" + "".join(f"<li>{e(x)}</li>" for x in costs["lines"]) + "</ul>") if costs["lines"] else
                   '<p class="empty">It could not be counted. Compare the tables below yourself.</p>' if not f["counted"] else "<p>Nothing changes in what they hold.</p>")
                  + ("<p><b>On the files that came while you decide:</b></p><ul class=plain data-later>" + "".join(f"<li>{e(x)}</li>" for x in costs["later"][-12:])
                     + "</ul>" if costs["later"] else ""),
                  lead="Counted by the system from the tables of the test and from the files themselves.")
    look = U.card("A second look at it", "<ul class=plain data-look>" + "".join(f"<li>{e(x)}</li>" for x in f["look"]) + "</ul>",
                  lead="Written by another run of the agent, which saw the change, its test and the figures above, and not how the change came about. "
                       "It decides nothing.")
    what = f["changes"]
    rules = ("" if not rewrites else
             f"<p><b>The fix also changes {W.count(len(rewrites), 'rule')} that the data is checked against.</b> "
             "A rule the fix changes is not counted as proof that the fix works, so you are asked to confirm each "
             "one when you approve:</p><ul class=plain>"
             + "".join(f"<li><b>{e(label)}</b>: {e('; '.join(x))}.</li>" for _, label, x in rewrites) + "</ul>")
    change = U.card(
        "What would change",
        f"<p>{e(f['purpose'])}</p>"
        + ("<p>To do that, it changes:</p><ul class=plain>" + "".join(f"<li>{e(x)}</li>" for x in what) + "</ul>" if what else
           ("<p>A rule is added that sets those rows aside.</p>" if contain else ""))
        + rules
        + "<p class=sm-note>Nothing is changed until you approve.</p>"
        + U.for_engineers((redefined_card(red) if need else "")
                          + (f"<p>Files: {', '.join(f'<code>{e(f)}</code>' for f in files)}.</p>" if files else "")
                          + (f'<details data-exact><summary>The exact change</summary>{diff_html(r["diff"])}</details>'
                             if r.get("diff") else '<p class="empty">No change to a file is recorded.</p>'),
                          eng, "For engineers: the exact change"))
    tested = U.card("How it was tested",
                    sentences(f["tested"])
                    + U.for_engineers((f'<div class="md" data-exact>{_md(r.get("validation"))}</div>' if r.get("validation") else "")
                                      + ("<p>In the test area, as recorded:</p><ul>"
                                         + "".join(f"<li>{e(x)}</li>" for x in rec["test_area"]) + "</ul>"
                                         if rec["test_area"] else ""), eng, "For engineers: every check, before and after"),
                    lead="The change was tried in the test area first, on a copy. Your live tables were not touched. Tested means: every table that reads "
                         "the source loads all the files with it, what failed passes, and what differs is what the change says. It does not mean "
                         "that it is right for your business: that is yours to say.")
    cmp_lines = f["compared"]
    compared = U.card("Compared with the table in use",
                      "".join((f"<p><b>{e(name)}</b></p>" if len(f["tables"]) > 1 else "") + sentences(x) for name, x in f["tables"])
                      if cmp_lines else
                      '<p class="empty">The fixed table was not compared with the table in use.</p>',
                      lead=("The fix was also loaded from all the files in the test area, as "
                            + (f"every one of the {len(f['tables'])} tables that read this source" if len(f["tables"]) > 1 else table)
                            + " would be loaded after you approve.") if cmp_lines else "")
    from ...healing import approving as APR
    if APR.running(proposal_id):
        approve = ('<p class="sm-note" data-approving>You approved it. Something came since it was tested, so every table it touches is loaded with it once '
                   "more in the test area. It is installed when that passes; this page shows how it ended.</p>")
    elif generating:
        approve = ('<p class="sm-note warn">A new pipeline is being built right now. You can approve when it has finished; '
                   "rejecting is possible now.</p>")
    else:
        labels = {x[0]: x[1] for x in rewrites}
        checks = ("<p><b>A second confirmation:</b> this fix changes " + W.count(len(need), "rule")
                  + ". Tick each one to say you have read what changes in it:</p>"
                  + "".join(f'<label class="tick"><input type="checkbox" name="confirm_check" value="{e(x)}" required> '
                            f'{e(labels.get(x) or W.name(x))}</label>' for x in need)) if need else ""
        if f["tried"] and not eng:
            approve = ('<p class="sm-note">A change there is an objection to is approved in the Engineer view only, by typing that you approve '
                       f'it all the same. <a class="btn" href="/view?mode=engineer&amp;back={quote("/review/" + proposal_id, safe="")}">'
                       "Open this page in the Engineer view</a></p>")
        else:
            approve = U.ask("Approve all the same" if f["tried"] else "Approve", (OBJECTION if f["tried"] else "") + f"<b>This changes your live data pipeline.</b> The change is installed, {e(table)} is "
                        "loaded again, and the system checks that what was seen is gone. It is closed only if that "
                        "check is clean. If something came since it was tested, every table it changes is loaded once more in the test area "
                        "first. Recorded with your name.", "/approve",
                        {"proposal_id": r["proposal_id"], "confirm": "apply"}, back, "Yes, approve and apply it",
                            primary=not f["tried"], extra=checks + (typed() if f["tried"] else ""))
    reject = U.ask("Reject", "Nothing is changed. What was seen stays open and waits for you.", "/reject",
                   {"proposal_id": r["proposal_id"]}, back, "Reject it", note="Why you reject it (needed)",
                   note_required=True, note_name="reason")
    back_to = "" if not f["tried"] or not n["choices"] else need_actions({**n, "proposal": None, "hold": None}, f"/evidence/{quote(str(inc.get('incident_id') or ''))}")
    decide = U.card("Your decision", f'<div class="acts">{approve}{reject}</div>{back_to}', hid="decide")
    engineer = U.for_engineers(
        f'<p>Proposal <code>{e(r["proposal_id"])}</code>, pipeline '
        f'<a href="/pipeline/{quote(pid)}"><code>{e(pid)}</code></a>, check '
        f'<code>{e(str(r.get("check_id")))}</code>, agent decision <code>{e(str(r.get("decision")))}</code>. Files: '
        + (", ".join(f"<code>{e(f)}</code>" for f in files) or "none") + ".</p>"
        + (f'<p>Compared with live, as recorded: {e(str(rec["compare"].get("text") or ""))}</p>' if rec["compare"] else ""),
        eng)
    last = "" if APR.running(proposal_id) or not (why := APR.refusal(proposal_id)) else U.card(
        "Your approval was not carried out", f"<p data-refused>{e(W.scrub(why))}</p>")
    body = (U.heading("A change that was tried, with an objection to it" if f["tried"] else
                      "A rule to set rows aside, for your approval" if contain else "A fix, for your approval",
                      f"{P.name(inc.get('check_id') or '')} in {w.where(inc)}.")
            + last + seen + before + first + against + ask + change + does + look + warn + tested + compared + decide + engineer)
    return U.page("Review", "home", body, eng, f"/review/{quote(proposal_id)}", now=w.now, refresh=True,
                  crumb=[("Proposals", "/proposals")] if eng else [("Home", "/")])


def seen_line(inc: dict, now) -> str:
    """"Seen today, 01:53 (first seen 6 December, 20:55)." (brief X3, 1.2): when it was seen THIS
    time, the first time kept as history."""
    at = W.when(seen_at(inc), now)
    if not at:
        return ""
    at = at[0].lower() + at[1:] if at.startswith(("Today", "Yesterday")) else at
    first = first_seen(inc)
    return f"Seen {at}" + (f" (first seen {W.when(first, now)})" if first else "") + "."


def _event(x: dict, w: M.World | None = None) -> str:
    """One recorded event of a finding, in words (plain.EVENTS)."""
    raw = x.get("reason") or str(x.get("to_status") or "").replace("_", " ")
    return W.scrub(P.event(raw, (lambda pid: w.table_name(w.pipeline_table(pid))) if w is not None else (lambda pid: pid)))


def render_evidence(w: M.World, iid: str, eng: bool, flash: str = "", flash_error: bool = False) -> str | None:
    from ..data import SEEN_AT
    rows = read_only(w.paths.incidents, f"SELECT *, {SEEN_AT} AS seen_at FROM incidents WHERE incident_id=?", (iid,))
    if not rows:
        return None
    inc = rows[0]
    from ..handled import _pretty, _triage
    quiet = F.is_quiet(inc)
    why, effect = P.handled(inc) if quiet and inc.get("status") == "resolved" else ("", "")
    fail = P.load_failure(inc, w.where(inc))
    period = inc.get("period") if P.has_period(inc.get("period")) else None
    facts = [("What happened" if fail else "What was seen", fail["what"] if fail else P.seen(inc, w.names)),
             ("Where", w.where(inc) + (f", {period}" if period else "")),
             ("Where it stands", "closed: a later load succeeded" if fail and inc.get("status") == "resolved"
              and inc.get("resolution") == "condition_gone" else w.finding_state(inc)["word"])]
    rel_said, rel_at = w.related_sentence(inc)
    if fail and rel_said:                       # the reason is an open finding: said once, with a link (X4, 4.2)
        facts.insert(1, ("Why", rel_said))
    if P.kind_of(inc["check_id"]) == P.OUTSIDE:   # what differs, when, since which load, by what (X5, stage 3)
        facts[1:1] = P.outside_facts(inc, lambda t: W.when(t, w.now))
    if fail:
        facts.append(("What it means for the data", fail["means"]))
    agent, tried = w.agent_said(inc)                # the agent's diagnosis is for the person too (X6, fault 22)
    if agent:
        facts.append(("What the system found", agent))
    if inc.get("proposal_id"):                      # what it asks the owner, and warns about, whatever came of it (AC, stage 4)
        from . import change as C
        dec = C.decision(w.paths, w.ws, str(inc["proposal_id"]))
        facts += [("What only you can decide", x) for x in C.decide(dec, w.tables_by_pipeline())]
        facts += [("What it warns about", x) for x in C.warned(dec, w.tables_by_pipeline()) if (dec or {}).get("warnings")]
    fs_word = str(((w.finding_state(inc).get("need") or {}).get("proposal") or {}).get("status") or "")
    if tried and inc.get("status") != "resolved":
        facts.append(("Why no fix is offered" if fs_word != TRIED else "What was tried", tried))
    if why:
        facts += [("Why nothing more was done", why)] + ([] if fail else [("What it means for the data", effect)])
    stopped = ""
    if fail and fail["checks"]:
        pid = str(inc.get("pipeline_id") or "")
        desc = {str(c.get("id")): str(c.get("description") or "") for c in (w.contracts.get(pid) or {}).get("checks") or []
                if isinstance(c, dict) and c.get("description")}
        from . import change as C
        names = [C.check_words("validate:" + c, w.source_name, desc) for c in fail["checks"]]
        stopped = ('<div class="setting"><div><b>The checks that stopped it</b><ul class="plain">'
                   + "".join(f"<li>{e(x[:1].upper() + x[1:])}</li>" for x in names)
                   + ("<li>and more</li>" if "..." in fail["raw"] else "") + "</ul></div></div>")
    summary = U.card("In short", "".join(f'<div class="setting"><div><b>{e(k)}</b><div class="sm-note">{e(v)}</div></div></div>'
                                         for k, v in facts) + stopped
)
    tri = ""
    recs = _triage(w.paths, iid)
    if recs:
        rec = recs[0]                                          # its figures are of the table it compared, which is named
        judged = w.table_name(str((rec.get("comparison") or {}).get("table") or w.pipeline_table(
            str(rec.get("pipeline_id") or inc.get("pipeline_id") or ""))))
        all_ = [w.table_name(w.pipeline_table(p)) for p in rec.get("same_for") or []]
        proofs = P.triage_proofs(rec, judged)
        if len(all_) > 1:
            proofs = [("Tables compared", f"{', '.join(all_)}: each was compared and is the same. The figures below are of {judged}.")] + proofs
        tri = U.card("The check the system ran", f'<p>{e(P.triage_words(recs[0]))}</p>'
                     + "".join(f'<div class="setting"><div><b>{e(k)}</b><div class="sm-note">{e(v)}</div></div></div>' for k, v in proofs)
                     + U.for_engineers(f'<p>{e(str(recs[0].get("why") or ""))}</p>', eng))
    ev = F.evidence(inc)
    # a real file has a name with an ending; the system's own markers for "a load" or "a table" are not files
    real = [Path(str(f)).name for f in (ev.get("affected_files") or []) if ":" not in str(f) and "." in Path(str(f)).name]
    files = ", ".join(e(f) for f in real)
    if str(inc.get("source_id") or "").startswith("table."):     # the subject is a table, not a file
        layer = str(inc["source_id"]).split(".")[1]
        kept = {"raw": "It keeps the rows as the source delivered them; the cleaned table is made from it.",
                "cleaned": "It keeps the source's rows with their types put right; the ready-to-use tables are made from it."}
        evidence = U.card("The table", f"<p><b>{e(w.where(inc))}</b></p><p class=\"sm-note\">"
                          f"{e(kept.get(layer, 'A ready-to-use table.'))}</p>")
    else:
        evidence = U.card("The files", f"<p>{files}</p>") if real else ""
    compared = ('<p>What the check compared, as it recorded it.</p>'
                f'<details><summary>What was expected</summary><pre class="diff">{e(W.scrub(_pretty(ev.get("expected"))))}</pre></details>'
                f'<details open><summary>What was found</summary><pre class="diff">{e(W.scrub(_pretty(ev.get("observed"))))}</pre></details>')
    events = read_only(w.paths.incidents, "SELECT * FROM events WHERE incident_id=? ORDER BY id", (iid,))
    history = U.card("Everything that happened", U.table(
        ["When", "What happened"], [[W.when(x["at"], w.now), _event(x, w)]
                                    for x in events], empty="Nothing is recorded.", widths=("24%", "76%")))
    ids = (f'<p>Incident <a href="/incident/{quote(iid)}"><code>{e(iid)}</code></a>, check '
           f'<code>{e(inc["check_id"])}</code>, status <code>{e(str(inc.get("status")))}</code>'
           + (f', proposal <a href="/review/{quote(inc["proposal_id"])}"><code>{e(inc["proposal_id"])}</code></a>'
              if inc.get("proposal_id") else "") + ".</p>")
    by = (ev.get("observed") or {}).get("made_by") if isinstance(ev.get("observed"), dict) else None
    if str(inc.get("source_id") or "").startswith("table."):
        ids += f"<p>Table <code>{e(str(inc['source_id']).removeprefix('table.'))}</code>" + (
            f", last changed by job <code>{e(str(by.get('job_id')))}</code> of <code>{e(str(by.get('user')))}</code>"
            if by else "") + ".</p>"
    raw = (f'<p>The error as the load recorded it:</p><pre class="diff">{e(fail["raw"])}</pre>' if fail and fail["raw"] else "")
    raw += "<p>What happened, as the system recorded it:</p><ul>" + "".join(
        f'<li>{e(W.when(x["at"], w.now))}: <code>{e(str(x.get("reason") or x.get("to_status") or ""))}</code></li>' for x in events) + "</ul>"
    # one block for engineers, at the end (brief X2): ids, the error as recorded, what the check compared
    engineer = U.for_engineers(ids + raw + compared, eng)
    # what a person can do here, and what would close it by itself (brief X2, stage 1 item 4)
    from .acts import person_actions
    from .home import need_actions
    back = f"/evidence/{quote(iid)}"
    need = next((n for n in w.needs if (n.get("incident") or {}).get("incident_id") == iid), None)
    if need:                                    # its own page offers these two in full (acts.py)
        need = {**need, "choices": [c for c in need.get("choices") or [] if c[1] != "stuck"]}
    own = re.sub(r'^<div class="acts">|</div>$', "", need_actions(need, back)) if need else ""
    own = re.sub(r'<a class="btn" href="/evidence/[^"]*">See the evidence</a>', "", own)
    acts = own + person_actions(w, inc, back, need, rows=True)
    if rel_at and rel_at not in acts:
        acts = f'<a class="btn" href="{e(rel_at)}" data-related>See what caused it</a>' + acts
    fs = w.finding_state(inc)                 # the one definition Home uses (brief X4, 4.1)
    if fs["review"] and f'/review/{quote(fs["review"])}' not in acts:
        acts = f'<a class="btn primary" href="/review/{quote(fs["review"])}">See the review</a>' + acts
    can = f"<p>{e(P.CAN_DO)}</p>" if tried and inc.get("status") != "resolved" else ""
    todo = U.card("What happens next", f'<p>{e(fs["next"])}</p>{can}'
                  + (f'<div class="acts">{acts}</div>' if acts else ""))
    body = (U.heading(P.name(inc["check_id"]), f"Found in {w.where(inc)}. {seen_line(inc, w.now)}") + summary + todo + tri + evidence + history
            + engineer)
    # its own buttons (close with a note, load anyway, ...) bring the person back here: what happened is said
    # here (X4, 7e: the click-through found no message after such a press)
    return U.page("Evidence", "activity", body, eng, f"/evidence/{quote(iid)}", flash=flash, flash_error=flash_error,
                  now=w.now, refresh=True,
                  crumb=[("Incidents", "/incidents")] if eng else [("Activity", "/activity")])
