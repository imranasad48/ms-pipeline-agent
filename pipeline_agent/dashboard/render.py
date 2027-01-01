"""Overview page (/): proposals awaiting approval first, then stat tiles, pipelines, recent
incidents and proposals, and the latest evaluation.

Static (`build`): no scripts, no forms. Live (`serve`, live=True): a two-step approve control
and a reject form on READY_FOR_APPROVAL cards, plus a small script that refreshes the page
content in place every 30 s -- never while a form field is focused or holds text, or while a
<details> (e.g. the approve confirmation) is open; scroll position is kept.
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

import datetime as dt
import json
from html import escape as e

from .. import plain as P
from .data import state_label
from .governance import audit_table
from .layout import (Links, Raw, a, code, diff_files, diff_html, fmt_int, fmt_ts, fmt_utc, heading,  # noqa: F401
                     markdown_to_html, page, sev, status_class, table, tag)

LIVE_REGION = "live-region"

def redefined_names(red: dict) -> list:
    """Names of the checks a proposal redefined (healing/redefined.py), in the order shown."""
    from pipeline_agent.healing.redefined import names
    return names(red or {})


def redefined_card(red: dict) -> str:
    """The definitions a proposal changed, before and after. Shown first on the card: a check the
    fix rewrote cannot vouch for the fix."""
    red = red or {}
    rows = []
    for c in red.get("checks") or []:
        name = "validate() (every check of this pipeline)" if c["id"] == "*" else c["id"]
        rows.append((name, c.get("change", "changed"), c.get("before", ""), c.get("after", "")))
    for src in red.get("sources") or []:
        rows.append((f"source:{src['id']}", "declaration changed: " + ", ".join(src.get("fields") or []),
                     src.get("before", ""), src.get("after", "")))
    if not rows:
        return ""
    body = "".join(f'<tr><td><code>{e(n)}</code><br><span class="muted">{e(ch)}</span></td>'
                   f'<td><pre class="def">{e(str(bf))}</pre></td><td><pre class="def">{e(str(af))}</pre></td></tr>'
                   for n, ch, bf, af in rows)
    return ('<div class="redefined"><h3>This proposal changes check definitions</h3>'
            f'<p><b>{_count(len(rows), 'definition')} are different after this fix.</b> A check the fix redefined is '
            'never counted as evidence that the fix works. Read each change: approving asks you to confirm '
            'each of them by name.</p>'
            '<table><thead><tr><th>check</th><th>before</th><th>after</th></tr></thead><tbody>'
            + body + "</tbody></table></div>")


def _ready_card(r: dict, live: bool, generating: dict | None = None) -> str:
    pid = e(r["proposal_id"])
    files = diff_files(r["diff"])
    red = r.get("redefined") or {}
    need = redefined_names(red)
    ids = r.get("incident_ids") or [r["incident_id"]]
    body = [f'<section class="card ready"><h2>Awaiting your approval &mdash; <code>{pid}</code></h2>',
            f'<p class="sub">{e(r["pipeline_id"])} &middot; <code>{e(r["check_id"])}</code> &middot; '
            + (f'period {e(str(r["period"]))} &middot; ' if r.get("period") else "")
            + f'incident{"s" if len(ids) > 1 else ""} ' + ", ".join(f"<code>{e(i)}</code>" for i in ids)
            + f' &middot; agent decision: {e(r["decision"] or "-")}</p>',
            redefined_card(red),
            '<h3>Diagnosis</h3>',
            f'<div class="md">{markdown_to_html(r["diagnosis"]) or "<p class=empty>No diagnosis recorded.</p>"}</div>',
            '<h3>Proposed change</h3>', diff_html(r["diff"]) if r["diff"] else '<p class="empty">No diff.</p>',
            '<h3>Validation (before vs after)</h3>',
            f'<div class="md">{markdown_to_html(r["validation"]) or "<p class=empty>No validation recorded.</p>"}</div>']
    if live:
        changes = (", ".join(f"<code>{e(f)}</code>" for f in files) if files
                   else "the staged files of this proposal")
        if generating:      # one pipeline job at a time: a job installing or uninstalling files would race this fix
            approve = (f'<p class="warn approve-locked">A pipeline is being generated '
                       f'(<a href="/jobs/{e(generating["job_id"])}">{e(generating["pipeline_id"])}</a>); '
                       'approve after it finishes. Reject is still available.</p>')
        else:
            approve = (
                '<details class="confirm"><summary class="btn approve">Approve &amp; apply&hellip;</summary>'
                '<div class="confirm-box">'
                f'<p><b>This changes production.</b> Files overwritten with the staged version: {changes}.</p>'
                f'<p>The incident{"s" if len(ids) > 1 else ""} move{"" if len(ids) > 1 else "s"} to <code>applied</code> and '
                'the fix is verified (the pipeline runs through Airflow, the affected periods are re-evaluated): '
                'resolved only if both are clean. The decision is logged with your name, channel '
                '<code>dashboard</code> and the time.</p>'
                f'<form method="post" action="/approve"><input type="hidden" name="proposal_id" value="{pid}">'
                '<input type="hidden" name="confirm" value="apply">'
                + ((f'<p class="warn"><b>Second confirmation.</b> This proposal redefines {_count(len(need), 'check')}. '
                    'Tick each one to confirm you have read its definition before and after:</p>'
                    + "".join(f'<label class="confirm-check"><input type="checkbox" name="confirm_check" '
                              f'value="{e(n)}" required> <code>{e(n)}</code></label>' for n in need)) if need else "")
                + '<button class="approve" type="submit">Confirm apply to production</button></form>'
                '</div></details>')
        body.append(
            '<div class="actions">' + approve +
            '<form method="post" action="/reject">'
            f'<input type="hidden" name="proposal_id" value="{pid}">'
            '<textarea name="reason" placeholder="Reason for rejecting (required)" required></textarea>'
            '<button class="reject" type="submit">Reject</button></form></div>')
    else:
        body.append(f'<p class="muted">Approve: <code>pa heal apply {pid}</code> &middot; '
                    'serve the live dashboard for buttons.</p>')
    return "".join(body) + "</section>"


def pipelines_table(pipelines: list[dict], open_by_pipeline: dict, links: Links) -> str:
    rows = [[a(links.pipeline(p["pipeline_id"]), p["pipeline_id"]), f"v{p['version']}", code(p["destination"]),
             "incremental" if p.get("load_mode") == "incremental" else "full rebuild",
             Raw(f'<span class="nowrap">{e(fmt_utc(p["last_loaded_at"]))}</span>') if p["last_loaded_at"] else Raw('<span class="muted">n/a</span>'),
             fmt_int(p["rows"]), open_by_pipeline.get(p["pipeline_id"], 0),
             Raw(f'<span class="muted">{e(p["note"])}</span>')] for p in pipelines]
    return table(["pipeline", "version", "destination", "load mode", "last load", "rows", "open incidents", "note"],
                 rows, {5, 6}, empty="No manifests found.")


def state_tag(r: dict) -> Raw:
    return tag(state_label(r), status_class(str(r.get("status") or "")))


def incident_rows(records: list[dict], links: Links, with_pipeline: bool = True) -> list[list]:
    return [[r["period"], sev(r["severity"]), state_tag(r),
             *([a(links.pipeline(r["pipeline_id"]), r["pipeline_id"])] if with_pipeline else []),
             r["source_id"], what_cell(r["check_id"]), r.get("check_family", ""), code(r["incident_id"])]
            for r in records]


def what_cell(check_id: str) -> Raw:
    """What an incident is about, in plain words, with the check's own id small beneath."""
    return Raw(f'{e(P.name(check_id))}<br><span class="muted small">{code(check_id)}</span>')


INCIDENT_HEADERS = ["period", "severity", "state", "pipeline", "source", "what was seen", "family", "id"]
HELD_NOTE = "the load of this source period is held"
ASK_NOTE, BLOCK_NOTE = "says to ask first", "the load is blocked until a person decides"


def incident_choices(r: dict) -> list:
    """What a person can decide about one incident, as [(action, case)]: the one rule of which
    decisions an incident offers, read by every page that shows them. ``action`` is what
    ``/incident-action`` takes; ``case`` says which of its uses it is. Empty: nothing to decide."""
    status = str(r.get("status") or "")
    check = str(r.get("check_id") or "")
    reason = str(r.get("reason") or "")
    if status == "contained_pending":
        return [("confirm", "set_aside"), ("release", "set_aside")]
    if check.startswith("warehouse.") and status != "resolved":
        if "rebuild from the sources: chosen by" in reason or not int(r.get("needs_human") or 0):
            return []                                   # being rebuilt: nothing left to decide
        return [("rebuild_table", "table"), ("meant_table", "table")]
    if str(r.get("check_family") or "") == "person" and status != "resolved":
        return [("resolve", "reported")]
    if check.startswith("schema.new_column:") and status in ("open", "escalated", "heal_failed") \
            and (int(r.get("needs_human") or 0) or int(r.get("backlog") or 0)):
        return [("load_column", "column"), ("ignore_column", "column")]
    if check in ("run_health.airflow_run_failed", "run_health.change_unconfirmed") and status in ("open", "escalated"):
        return [("load_again", "load")]
    if check.startswith("result.assumed_rule:") and status in ("open", "escalated", "heal_failed"):
        return [("rule_gone", "rule"), ("rule_right", "rule"), ("close", "stuck")]
    if check == "files.unplaced" and status in ("open", "escalated", "heal_failed"):
        return [("connect_files", "files"), ("set_files_aside", "files")]
    if status in ("open", "escalated") and any(n in reason for n in (ASK_NOTE, BLOCK_NOTE)):
        return [("heal_this", "policy"), ("resolve", "policy")]
    if status == "open" and int(r.get("backlog") or 0) or (status == "escalated" and HELD_NOTE in reason):
        return [("heal_this", "queue")]
    return []


def incident_action(r: dict, tables=()) -> Raw:
    """What a person can decide about one incident, as forms (the live server; lifecycle.py says
    what each does). Empty when there is nothing to decide here."""
    iid = e(str(r["incident_id"]))

    def form(action: str, label: str, text: str, note: str | None, cls: str = "secondary") -> str:
        field = "" if note is None else (
            f'<textarea name="note" placeholder="{e(note)}"{" required" if action == "release" else ""}></textarea>')
        if action == "load_column" and len(tables) > 1:
            field += "<p>Which table(s) should have it?</p>" + "".join(
                f'<label class="tick"><input type="checkbox" name="table" value="{e(t)}"> {e(t)}</label>' for t in tables)
        return (f'<details class="confirm"><summary class="btn {cls}">{e(label)}&hellip;</summary>'
                f'<div class="confirm-box"><p>{text}</p><form method="post" action="/incident-action">'
                f'<input type="hidden" name="incident_id" value="{iid}">'
                f'<input type="hidden" name="action" value="{action}">{field}'
                f'<button class="{cls}" type="submit">{e(label)}</button></form></div></details>')

    col = e(str(r.get("check_id") or "").split(":", 1)[1]) if ":" in str(r.get("check_id") or "") else ""
    said = {
        ("confirm", "set_aside"): ("Confirm bad", "The rows this incident's rule set aside are bad. They stay set "
                                   "aside and the incident is closed. Recorded with your name.", "Why (optional)", "secondary"),
        ("release", "set_aside"): ("Release rows", "<b>These values are real.</b> The rule is taken out of the contract "
                                   "again (validated on the full data first) and the rows load with the pipeline's next run. "
                                   "Refused, with the reason, if a check of the pipeline rejects them.",
                                   "Your statement: why the values are real (required)", "approve"),
        ("rebuild_table", "table"): ("Rebuild from sources", "The table is loaded again from its sources by its "
                                     "pipeline's normal load, and holds what its loads write. Recorded with your name.", None,
                                     "approve"),
        ("meant_table", "table"): ("I made this change on purpose", "Recorded with your name; the table stays as "
                                   "it is for now. <b>The next full load of the pipeline replaces it</b> with what its sources "
                                   "give.", "What was changed, and why (optional)", "secondary"),
        ("resolve", "reported"): ("Close", "You reported this incident; only a person closes it. Recorded with your "
                                  "name.", "What was done about it (optional)", "secondary"),
        ("load_column", "column"): ("Load it", f"The system works out how to add <b>{col}</b> to the pipeline and "
                                    "its table, with the values as delivered, and shows you the change. Nothing is installed "
                                    "until you approve it.", None, "approve"),
        ("ignore_column", "column"): ("Ignore it", f"<b>{col}</b> is recorded in the pipeline's contract as known "
                                      "and not loaded. The table stays as it is and this is not raised again. Recorded with your "
                                      "name.", None, "secondary"),
        ("heal_this", "policy"): ("Propose a fix", "The system examines it and proposes a change you approve or "
                                  "reject. Nothing is installed without you.", None, "secondary"),
        ("resolve", "policy"): ("Close", "Nothing needs to change. The finding is closed with your name and is "
                                "not raised again for the same data.", "Why (optional)", "secondary"),
        ("load_again", "load"): ("Load it again now", "One load of this pipeline starts now, in Airflow. The finding closes when "
                                 "a load succeeds.", None, "approve"),
        ("set_files_aside", "files"): ("Set aside", "These files are not for the tables. They are listed on the page of the "
                                       "source, where this can be taken back.", "Why (optional)", "secondary"),
        ("rule_gone", "rule"): ("These rows are real", "The rule is taken out of the table's contract. Recorded with your name.", None, "approve"),
        ("rule_right", "rule"): ("The rule is right", "It is confirmed in the contract. From the next load on, a load that breaks it stops, also "
                                 "for the rows that break it now.", None, "secondary"),
        ("close", "stuck"): ("Close", "The rule stays one that only tells. This is not raised again for as many rows or fewer.",
                             "Why it can be closed (needed)", "secondary"),
        ("heal_this", "queue"): ("Heal this", "Send this incident through the normal queue: triage, then the "
                                 "healing agent, then a proposal you approve or reject.", None, "secondary"),
    }
    out = []
    for choice in incident_choices(r):
        if choice[0] == "connect_files":
            out.append('<a class="btn secondary" href="/setup?add=1">Connect as a new source</a>')
            continue
        label, text, note, cls = said[choice]
        out.append(form(choice[0], label, text, note, cls))
    return Raw("".join(out))


def _json_tables(r: dict) -> list:
    """The pipelines a finding concerns, as it recorded them."""
    try:
        return list((json.loads(r.get("observed_json") or "{}") or {}).get("tables") or [])
    except (ValueError, AttributeError):
        return []


def decisions_card(records: list, links: Links, live: bool) -> str:
    """The open incidents a person can decide something about, each with its actions."""
    items = []
    for r in records:
        tables = r.get("tables") or _json_tables(r)
        act = incident_action(r, tables)
        if not str(act):
            continue
        items.append('<div class="decision"><div class="what">'
                     f'{state_tag(r)} {a(links.pipeline(r["pipeline_id"]), r["pipeline_id"])} &middot; '
                     f'{e(str(r["source_id"]))} &middot; {e(str(r["period"]))} &middot; <code>{e(str(r["check_id"]))}</code> '
                     f'<span class="muted"><code>{e(str(r["incident_id"]))}</code></span>'
                     f'<div class="muted">{e(P.seen(r))}</div></div>'
                     + (f'<div class="actions">{act}</div>' if live else "") + "</div>")
    if not items:
        return ""
    return ('<section class="card decisions"><h2>Waiting for your decision '
            f'<span class="more muted">{len(items)}</span></h2>'
            + ("" if live else '<p class="muted"><code>pa heal confirm|release|resolve|this &lt;incident&gt;</code>, '
                               'or the live dashboard for buttons.</p>')
            + "".join(items[:MAX_DECISIONS])
            + (f'<p class="muted">{len(items) - MAX_DECISIONS} more: narrow the list with the filters below.</p>'
               if len(items) > MAX_DECISIONS else "") + "</section>")


MAX_DECISIONS = 12


def report_card(pipelines: list, live: bool) -> str:
    """The form for an incident a person reports (no check fired)."""
    h = '<details class="card"><summary>Report an incident no check raised</summary>'
    if not live:
        return h + ('<p class="muted"><code>pa heal report --pipeline P --source S --period D --text "..."</code> '
                    '(or the live dashboard).</p></details>')
    opts = "".join(f'<option value="{e(p)}">{e(p)}</option>' for p in pipelines)
    return (h + '<p class="muted">The healing agent diagnoses it and recommends; triage does not apply, and the system '
            'never closes it: only you do.</p>'
            '<form class="filters" method="post" action="/report-incident">'
            f'<label>pipeline<select name="pipeline_id" required>{opts}</select></label>'
            '<label>source id<input type="text" name="source_id" required placeholder="a source of that pipeline"></label>'
            '<label>source period<input type="text" name="period" required placeholder="2026-08-14 or 2026-W33"></label>'
            '<label class="wide">what looks wrong<textarea name="text" required '
            'placeholder="What you saw, in your words"></textarea></label>'
            '<button class="secondary" type="submit">Report</button></form></details>')


def runtime_banner(rt: dict | None) -> str:
    """What the service is doing right now: replay clock, running heals and verifications."""
    if not rt:
        return ""
    out = []
    ck = rt.get("clock") or {}
    if ck.get("mode") == "replay":
        out.append('<section class="card notice warn replay"><b>Replay mode.</b> Schedule checks judge time as of '
                   f'<code>{e(str(ck.get("as_of", "")))}</code>, not the wall clock. '
                   '<code>pa clock advance &lt;duration&gt;</code> moves it; <code>pa clock live</code> returns to now.</section>')
    for j in (rt.get("queue") or {}).get("open") or []:
        if j["kind"] in ("heal", "verify"):
            verb = {"heal": "Healing", "verify": "Verifying an approved fix for"}[j["kind"]]
            out.append(f'<section class="card notice warn">{verb} <code>{e(str(j.get("what") or ""))}</code> '
                       f'({e(j["status"])}, attempt {e(str(j["attempts"]))}) &mdash; '
                       + ("a proposal will appear here when ready." if j["kind"] == "heal"
                          else "the incident resolves only if the run and the re-evaluated periods are clean.")
                       + "</section>")
    return "".join(out)


def latest_evaluation(d: dict) -> str:
    """The latest evaluation results (evaluation/latest.py), read where the workspace keeps them."""
    from ..evaluation.latest import card_html
    out = card_html(d["evaluation_root"]) if d.get("evaluation_root") else ""
    ev = d.get("evaluation")
    if not out and ev:                       # no scored result files: the summary as it was written, with its date
        at = f' <span class="muted">(generated {e(fmt_ts(ev["generated"]))})</span>' if ev.get("generated") else ""
        out = f'<div class="md">{markdown_to_html(ev["markdown"])}</div>{at}'
    return out


def render(d: dict, now: dt.datetime | None = None, live: bool = False, flash: str = "",
           flash_error: bool = False, generating: dict | None = None, runtime: dict | None = None) -> str:
    links = Links(live, {p["pipeline_id"] for p in d["pipelines"]})
    inc = d["incidents"]
    sev_counts = inc["by_severity"]
    pending = d["proposal_counts"].get("READY_FOR_APPROVAL", 0)
    s = []
    if flash:
        s.append(f'<section class="card notice{" err" if flash_error else ""}">{e(flash)}</section>')
    s.append(runtime_banner(runtime))
    ready = d.get("ready", [])
    s += [_ready_card(r, live, generating) for r in ready]
    if not ready:
        s.append('<section class="card"><p class="empty">No proposals awaiting approval.</p></section>')

    needs = d.get("needs_you")
    tiles = ([(needs, "need you (the count Home shows)", "warn" if needs else "", "/activity?show=needs")]
             if needs is not None and live else [])
    tiles += [(inc["open"], "open incidents", "", links.incidents()),
             (sev_counts["critical"], "critical", "critical", links.incidents(severity="critical")),
             (sev_counts["warn"], "warn", "warn", links.incidents(severity="warn")),
             (sev_counts["info"], "info", "info", links.incidents(severity="info")),
             (len(d["pipelines"]), "pipelines", "", links.pipelines()),
             (pending, "proposals awaiting approval", "warn" if pending else "",
              links.proposals("READY_FOR_APPROVAL"))]
    feed = d.get("feed") or []
    unseen = sum(1 for x in feed if not x["acknowledged"])
    tiles.insert(4, (unseen, "handled automatically, not looked at yet", "info" if unseen else "", links.handled()))
    biz = d.get("business") or {}
    if biz.get("rules") or biz.get("open"):
        tiles.insert(5, (biz.get("open", 0), "business alerts open", "business" if biz.get("open") else "", links.business()))
    s.append('<div class="grid tiles">' + "".join(
        f'<a class="tile press" href="{e(href)}"><div class="n {c}">{n}</div><div class="l">{e(label)}</div></a>'
        for n, label, c, href in tiles) + "</div>")

    from .handled import overview_card
    from .business import overview_card as business_card
    s.append(business_card(d.get("business") or {}, links))
    s.append(overview_card(feed, links, live))
    s += [f'<section class=card><h2>Pipelines <a class="more" href="{e(links.pipelines())}">all pipelines &rarr;</a></h2>',
          pipelines_table(d["pipelines"], inc.get("by_pipeline", {}), links), "</section>"]

    other = ", ".join(f"{v} {e(k.replace('_', ' '))}" for k, v in sorted(inc["status_counts"].items())) or "none"
    s += [f'<section class=card><h2>Open incidents <a class="more" href="{e(links.incidents())}">all incidents &rarr;</a></h2>',
          f'<p class="sub">{inc["open"]} open of {inc["total"]} recorded'
          + (f" &middot; {needs} need you" if needs else "")
          + (f" &middot; periods {e(inc['date_range'][0])} &rarr; {e(inc['date_range'][1])}"
             if inc["date_range"] else "") + f" &middot; {other}</p>",
          "<h3>Most recent open</h3>",
          table(INCIDENT_HEADERS, incident_rows(inc["recent_open"][:8], links), empty="No open incidents."),
          "<h3>Recently resolved</h3>",
          table(["period", "how it ended", "pipeline", "what was seen", "id"],
                [[r["period"], state_tag(r), a(links.pipeline(r["pipeline_id"]), r["pipeline_id"]),
                  what_cell(r["check_id"]), code(r["incident_id"])] for r in inc.get("recent_closed", [])[:5]],
                empty="Nothing resolved yet."),
          "</section>"]

    counts = " ".join(f'<a href="{e(links.proposals(k))}">{tag(f"{k}: {v}", status_class(k))}</a>'
                      for k, v in sorted(d["proposal_counts"].items()))
    s += [f'<section class=card><h2>Healing proposals <a class="more" href="{e(links.proposals())}">all proposals &rarr;</a></h2>',
          f'<p class="chips">{counts}</p>' if counts else "",
          audit_table(d.get("audit", [])[:8], links, empty="No proposals yet."), "</section>"]

    ev = latest_evaluation(d)
    if ev:                                    # F8: the latest results on disk, with their dates; nothing when none
        s.append(f'<section class=card><h2>Latest evaluation</h2>{ev}</section>')

    body = heading("Overview", "What needs a decision now, then the state of every pipeline.") \
        + f'<div id="{LIVE_REGION}">' + "\n".join(s) + "</div>"
    return page("Overview", "overview", body, links, now, head_extra="",
                foot_note="content updates every 30 s, paused while you type" if live else "")

