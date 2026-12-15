"""Two pages a decision leads to: the review of a proposed change (what was seen, what would
change, how it was tested, approve or reject) and the evidence of one finding. Both say what the
technical pages say, in plain words; the approve and reject buttons send the same forms."""
from __future__ import annotations

from html import escape as e
from pathlib import Path
from urllib.parse import quote

from ... import feed as F
from ... import plain as P
from ...state import read_only
from ..layout import diff_files, diff_html, markdown_to_html
from . import frame as U
from . import model as M
from . import words as W


def _md(text: str) -> str:
    return markdown_to_html(W.scrub(text)) if text else ""


def render_review(w: M.World, proposal_id: str, eng: bool, generating: dict | None = None) -> str | None:
    n = next((x for x in w.needs if x.get("proposal") and x["proposal"]["proposal_id"] == proposal_id), None)
    if n is None:
        row = next((r for r in w.d.get("audit") or [] if r["proposal_id"] == proposal_id), None)
        if row is None:
            return None
        said = {"APPLIED": "approved", "REJECTED": "rejected"}.get(row.get("status"), "no longer waiting")
        body = (U.heading("This change is no longer waiting", f"It was {said}"
                          + (f" by {row['decided_by']}" if row.get("human_decision") else "") + ".")
                + U.card("Nothing to decide", '<p class="empty">You can find it in the decision record under '
                         '<a href="/governance#record">Governance</a>.</p>'))
        return U.page("Review", "home", body, eng, f"/review/{quote(proposal_id)}", now=w.now)
    r, inc = n["proposal"], n["incident"]
    table = w.table_name(w.pipeline_table(r["pipeline_id"]))
    contain = n["kind"] == "set_aside_proposal"
    files = diff_files(r.get("diff") or "")
    from ..render import redefined_card, redefined_names
    need = redefined_names(r.get("redefined") or {})
    back = "/"
    seen = U.card("What was seen", f'<p>{e(P.seen(inc))}</p><p class="note">Found in {e(w.where(inc))}'
                  + (f', for {e(str(inc.get("period")))}' if inc.get("period") not in (None, "", "-") else "") + ".</p>"
                  + (f'<div class="md">{_md(r.get("diagnosis"))}</div>' if r.get("diagnosis") else ""))
    change = U.card(
        "What would change",
        (f"<p>A rule is added that keeps the affected rows out of {e(table)}. The good rows load; the others are "
         "kept, with the reason, for you to look at.</p>" if contain else
         f"<p>The way {e(table)} is built changes in {W.count(len(files), 'file')}. Nothing is changed until you approve.</p>")
        + (redefined_card(r.get("redefined") or {}) if need else "")
        + (f'<details data-exact><summary>The exact change</summary>{diff_html(r["diff"])}</details>' if r.get("diff") else
           '<p class="empty">No change to a file is recorded.</p>'))
    tested = U.card("How it was tested", f'<div class="md" data-exact>{_md(r.get("validation"))}</div>' if r.get("validation")
                    else '<p class="empty">No test result is recorded.</p>',
                    lead="The change was tried in the test area first, on a copy. Your live tables were not touched.")
    if generating:
        approve = ('<p class="note warn">A new pipeline is being built right now. You can approve when it has finished; '
                   "rejecting is possible now.</p>")
    else:
        checks = ("<p><b>This change also rewrites " + W.count(len(need), "check") + ".</b> Tick each one to confirm "
                  "you have read it before and after:</p>"
                  + "".join(f'<label class="tick"><input type="checkbox" name="confirm_check" value="{e(x)}" required> '
                            f'{e(x)}</label>' for x in need)) if need else ""
        approve = U.ask("Approve", f"<b>This changes your live data pipeline.</b> The change is installed, {e(table)} is "
                        "loaded again, and the system checks that what was seen is gone. It is closed only if that "
                        "check is clean. Recorded with your name.", "/approve",
                        {"proposal_id": r["proposal_id"], "confirm": "apply"}, back, "Yes, approve and apply it",
                        primary=True, extra=checks)
    reject = U.ask("Reject", "Nothing is changed. What was seen stays open and waits for you.", "/reject",
                   {"proposal_id": r["proposal_id"]}, back, "Reject it", note="Why you reject it (needed)",
                   note_required=True, note_name="reason")
    decide = U.card("Your decision", f'<div class="acts">{approve}{reject}</div>', hid="decide")
    engineer = U.for_engineers(
        f'<p>Proposal <a href="/proposal/{quote(r["proposal_id"])}"><code>{e(r["proposal_id"])}</code></a>, pipeline '
        f'<a href="/pipeline/{quote(r["pipeline_id"])}"><code>{e(r["pipeline_id"])}</code></a>, check '
        f'<code>{e(str(r.get("check_id")))}</code>, agent decision <code>{e(str(r.get("decision")))}</code>. Files: '
        + (", ".join(f"<code>{e(f)}</code>" for f in files) or "none") + ".</p>", eng)
    body = (U.heading("A rule to set rows aside, for your approval" if contain else "A fix, for your approval",
                      f"{P.name(inc.get('check_id') or '')} in {w.where(inc)}.")
            + seen + change + tested + decide + engineer)
    return U.page("Review", "home", body, eng, f"/review/{quote(proposal_id)}", now=w.now)


def render_evidence(w: M.World, iid: str, eng: bool) -> str | None:
    rows = read_only(w.paths.incidents, "SELECT * FROM incidents WHERE incident_id=?", (iid,))
    if not rows:
        return None
    inc = rows[0]
    from ..handled import _pretty, _triage
    quiet = F.is_quiet(inc)
    why, effect = P.handled(inc) if quiet and inc.get("status") == "resolved" else ("", "")
    facts = [("What was seen", P.seen(inc)),
             ("Where", w.where(inc) + (f", {inc.get('period')}" if inc.get("period") not in (None, "", "-") else "")),
             ("Where it stands", P.state(inc))]
    if why:
        facts += [("Why nothing more was done", why), ("What it means for the data", effect)]
    summary = U.card("In short", "".join(f'<div class="setting"><div><b>{e(k)}</b><div class="note">{e(v)}</div></div></div>'
                                         for k, v in facts))
    tri = ""
    recs = _triage(w.paths, iid)
    if recs:
        cmp_ = recs[0].get("comparison") or {}
        tri = U.card("The check the system ran", f'<p>{e(W.scrub(recs[0].get("why") or ""))}</p>'
                     + (f'<p class="note">Loaded as delivered: {cmp_.get("rows_a")} rows. With what was seen taken out: '
                        f'{cmp_.get("rows_b")} rows. The two tables are {"identical" if cmp_.get("equal") else "different"}.</p>'
                        if cmp_ else ""))
    ev = F.evidence(inc)
    # a real file has a name with an ending; the system's own markers for "a load" or "a table" are not files
    real = [Path(str(f)).name for f in (ev.get("affected_files") or []) if ":" not in str(f) and "." in Path(str(f)).name]
    files = ", ".join(e(f) for f in real)
    evidence = U.card("The files", f'<p>{files}</p>') if real else ""
    compared = U.for_engineers('<p>What the check compared, as it recorded it.</p>'
                      f'<details><summary>What was expected</summary><pre class="diff">{e(W.scrub(_pretty(ev.get("expected"))))}</pre></details>'
                      f'<details open><summary>What was found</summary><pre class="diff">{e(W.scrub(_pretty(ev.get("observed"))))}</pre></details>', eng)
    events = read_only(w.paths.incidents, "SELECT * FROM events WHERE incident_id=? ORDER BY id", (iid,))
    history = U.card("Everything that happened", U.table(
        ["When", "What happened"], [[W.when(x["at"], w.now), W.scrub(x["reason"] or str(x["to_status"]).replace("_", " "))]
                                    for x in events], empty="Nothing is recorded.", widths=("24%", "76%")))
    engineer = U.for_engineers(f'<p>Incident <a href="/incident/{quote(iid)}"><code>{e(iid)}</code></a>, check '
                               f'<code>{e(inc["check_id"])}</code>, status <code>{e(str(inc.get("status")))}</code>'
                               + (f', proposal <a href="/proposal/{quote(inc["proposal_id"])}"><code>{e(inc["proposal_id"])}</code></a>'
                                  if inc.get("proposal_id") else "") + ".</p>", eng)
    body = (U.heading(P.name(inc["check_id"]), f"Found in {w.where(inc)}.") + summary + tri + evidence + history + compared + engineer)
    return U.page("Evidence", "activity", body, eng, f"/evidence/{quote(iid)}", now=w.now)
