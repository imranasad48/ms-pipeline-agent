"""Pipelines, per-pipeline, Incidents and Proposals pages, plus `route()`: the single
path -> page dispatcher used by both the live server and the static build.

Unknown pipeline ids give a 404 page; filter values that match nothing give an empty state.
Nothing here writes state or reads the evaluation's ground-truth manifest.
"""
from __future__ import annotations

from .. import plain as P
from ..dashboard.ui.words import count as _count

import datetime as dt
import urllib.parse
from html import escape as e
from pathlib import Path

import pandas as pd

from .data import (load_holds, load_triage, read_manifest, INCIDENT_FILTERS, RESOLVED, SEVERITIES, unresolved, Paths, assemble, filter_incidents, load_incidents,
                   load_check_status, parse_incident_filters, summarize_audit)
from .governance import (assemble_governance, audit_stats, audit_table, load_contracts, provenance_html,
                         render_governance)
from .layers import tables_card
from .layout import (Links, Raw, a, bars, code, fmt_int, fmt_ts, fmt_utc, heading, not_found, page, sev, static_name,
                     status_class, table, tag)
from .render import (INCIDENT_HEADERS, decisions_card, incident_rows, pipelines_table, render, report_card,
                     state_tag)

MAX_INCIDENT_ROWS = 500
FILTER_LABEL = {"severity": "severity", "pipeline": "pipeline", "source": "source", "family": "check family", "period": "source period", "state": "state"}


def _open(df: pd.DataFrame) -> pd.DataFrame:
    return unresolved(df)


def _vc(df: pd.DataFrame, col: str) -> dict:
    return {str(k): int(v) for k, v in df[col].value_counts().items()} if len(df) else {}


# ------------------------------------------------------------------ pipelines
def loaded_cell(ts) -> Raw:
    """loaded_at is stored in UTC: shown with its zone, and with this computer's time beside it, as the
    everyday pages show it (X6, fault 42)."""
    from .ui import words as W
    here = W.parse_time(ts)
    return (Raw(f'<span class="nowrap">{e(fmt_utc(ts))}</span>' + (f'<br><span class="muted nowrap">{here:%H:%M} here</span>' if here else "")) if ts
            else Raw('<span class="muted">n/a</span>'))


def airflow_cell(pid: str, status: dict | None) -> Raw:
    """Pipelines-table cell from the cached Airflow status (never a live Airflow call)."""
    if status is None:
        return Raw('<span class="muted">live only</span>')
    dags = status.get("dags")
    if dags is None:
        return Raw(f'<span class="muted" title="{e(status.get("error") or "")}">'
                   f'{"unavailable" if status.get("error") else "checking&hellip;"}</span>')
    i = dags.get(pid)
    if i is None:
        return Raw('<span class="muted">not in Airflow</span>')
    out = str(tag("paused", "muted") if i.get("paused") else tag("enabled", "ok"))
    if i.get("last_run_state"):
        out += f' <span class="muted">last run</span> {tag(i["last_run_state"])}'
    return Raw(out)


def airflow_card(pid: str, status: dict | None, live: bool, generating: dict | None, has_dag: bool) -> str:
    h = '<section class="card"><h2>Airflow</h2>'
    if status is None:
        return h + ('<p class="muted">Airflow status is shown by the live server '
                    '(<code>pa up</code>).</p></section>')
    dags, err = status.get("dags"), status.get("error") or ""
    i = (dags or {}).get(pid)
    if dags is None:
        kv = f'<p class="muted">{e("Airflow is unavailable: " + err if err else "Checking Airflow status…")}</p>'
    elif i is None:
        kv = f'<p class="muted">Airflow has not registered a DAG <code>{e(pid)}</code> yet.</p>'
    else:
        last = (f'{tag(i["last_run_state"])} <span class="nowrap">{e(fmt_utc(i.get("last_run_time")))}</span> '
                f'<code class="small">{e(i.get("last_run_id") or "")}</code>' if i.get("last_run_state")
                else '<span class="muted">never run</span>')
        kv = ('<dl class="kv">'
              f'<dt>DAG</dt><dd>{tag("paused", "muted") if i.get("paused") else tag("enabled", "ok")}'
              f'{" runs on its schedule" if not i.get("paused") else " not scheduled"}</dd>'
              f'<dt>schedule</dt><dd>{e(i.get("schedule") or "-")}</dd>'
              f'<dt>last run</dt><dd>{last}</dd></dl>')
    age = status.get("age_s")
    note = (f'<p class="muted small">Status as of {int(age)} s ago'
            + (f'; latest refresh failed: {e(err)}' if err and dags is not None else "") + ".</p>"
            if age is not None else "")
    ctl = ""
    if not live:
        pass
    elif not has_dag:
        ctl = (f'<p class="muted">No <code>pipelines/{e(pid)}_dag.py</code> in this workspace (a system DAG or '
               'not generated), so the dashboard does not switch it on or off.</p>')
    elif generating:
        ctl = (f'<p class="warn">A job is running (<a href="/jobs/{e(generating["job_id"])}">'
               f'{e(generating["pipeline_id"])}</a>); try again after it finishes.</p>')
    else:
        ctl = ('<details class="confirm"><summary class="btn approve">Enable schedule and run now&hellip;</summary>'
               '<div class="confirm-box">'
               f'<p><b>This switches the DAG <code>{e(pid)}</code> on in Airflow</b>: from now on Airflow runs it on '
               'its schedule. It also triggers one run now and follows it on a job page.</p>'
               '<p>The dashboard first checks that Airflow can import the DAG and that catchup is off. '
               'If the run fails, the DAG is paused again.</p>'
               f'<form method="post" action="/pipeline/{e(pid)}/orchestrate">'
               '<button class="approve" type="submit">Confirm: enable and run now</button></form>'
               '</div></details>')
    return h + kv + note + ctl + "</section>"


def latest_run(warehouse: Path, pid: str) -> dict | None:
    """The pipeline's latest run from the run metadata tables (runtime pipelines), or None."""
    from ..runtime import metadata as M
    try:
        return M.latest_run(warehouse, pid)
    except Exception:                                   # noqa: BLE001 (no metadata yet / unreadable)
        return None


def run_card(run: dict | None) -> str:
    """Latest run: what it read, built and wrote, and each validation check's result."""
    h = '<section class="card"><h2>Latest run</h2>'
    if not run:
        return h + ('<p class="muted">No run recorded in the run metadata yet (a pipeline built on the '
                    'runtime records every run in <code>_pa_runs</code>).</p></section>')
    kv = ('<dl class="kv">'
          f'<dt>run</dt><dd><code>{e(run.get("run_id") or "")}</code> {tag(run.get("status") or "-")} '
          f'<span class="muted">{e(run.get("origin") or "")}</span></dd>'
          f'<dt>phase</dt><dd>{e(run.get("phase") or "-")}</dd>'
          f'<dt>started</dt><dd class="nowrap">{e(fmt_utc(run.get("started_at")))}</dd>'
          f'<dt>finished</dt><dd class="nowrap">{e(fmt_utc(run.get("finished_at")) or "-")}</dd>'
          f'<dt>rows read</dt><dd>{fmt_int(run.get("rows_read"))}</dd>'
          f'<dt>rows built</dt><dd>{fmt_int(run.get("rows_built"))}</dd>'
          f'<dt>rows written</dt><dd>{fmt_int(run.get("rows_written"))}</dd>'
          f'<dt>rows set aside</dt><dd>{fmt_int(sum(o["rows"] or 0 for o in run.get("quarantine") or []))} '
          f'by {_count(len(run.get("quarantine") or []), 'quarantine rule')}</dd>'
          f'<dt>checks</dt><dd>{fmt_int(run.get("checks_total"))} recorded, '
          f'{fmt_int(run.get("checks_failed"))} failed</dd>'
          + (f'<dt>error</dt><dd class="warn">{e(run["error"])}</dd>' if run.get("error") else "")
          + "</dl>")
    srcs = table(["source", "files", "rows", "bad files"],
                 [[code(x["source_id"]), fmt_int(x["files"]), fmt_int(x["rows"]), fmt_int(x["bad_files"])]
                  for x in run.get("sources") or []], {1, 2, 3}, empty="No sources recorded.")
    checks = table(["check", "type", "result", "rows checked", "failing rows", "message"],
                   [[code(c["check_id"]), c.get("check_type") or "", tag("pass" if c["passed"] else "fail"),
                     fmt_int(c.get("rows_checked")), fmt_int(c.get("failing_rows")), c.get("message") or ""]
                    for c in run.get("checks") or []], {3, 4},
                   empty="No checks recorded (the run stopped before validation).")
    return h + kv + "<h3>Sources read</h3>" + srcs + "<h3>Validation checks</h3>" + checks + "</section>"


def holds_card(holds: dict, links: Links, live: bool, only: str | None = None) -> str:
    """The circuit breaker: which loads are held, by which incident, and the "load anyway" decision."""
    rows = []
    for pid, hs in sorted(holds.items()):
        if only and pid != only:
            continue
        for h in hs:
            form = (f'<form method="post" action="/load-anyway" class="inline">'
                    f'<input type="hidden" name="incident_id" value="{e(h["incident_id"])}">'
                    '<label><input type="checkbox" name="confirm" value="load"> I know the period is '
                    'missing, incomplete or stale</label> '
                    '<button class="approve" type="submit">Load anyway</button></form>') if live else (
                f'<code>pa heal load-anyway {e(h["incident_id"])}</code>')
            if not P.loadable(h.get("check_id") or ""):
                form = e(P.NOT_LOADABLE_WHY)
            rows.append([a(links.pipeline(pid), pid), h.get("source_id", ""), h.get("period", ""),
                         code(h.get("check_id", "")), code(h.get("incident_id", "")), Raw(form)])
    if not rows:
        return ""
    return ('<section class="card notice warn"><h2>Held loads</h2>'
            '<p>A source period is missing, incomplete or stale. The loads below are held: each run is recorded '
            'as <b>held</b>, reads nothing, and the table keeps its last good state. A hold ends when its incident '
            'resolves (the file arrives) or when a person chooses to load anyway; that choice is recorded.</p>'
            + table(["pipeline", "source", "period", "check", "incident", "decision"], rows) + "</section>")


def quarantine_card(warehouse: Path, pid: str, run: dict | None) -> str:
    """Rows set aside by the contract's quarantine rules: per rule for the latest run, then the rows."""
    from ..runtime import metadata as M
    per_rule = (run or {}).get("quarantine") or []
    try:
        rows = M.quarantine_rows(warehouse, pid, limit=50)
    except Exception:                                   # noqa: BLE001
        rows = []
    if not per_rule and not rows:
        return ""
    h = ('<section class="card"><h2>Quarantine</h2><p class="muted">Rows a contract rule set aside instead of '
         'blocking the load: they are not in the table; the reason and the original values are kept in '
         '<code>_pa_quarantine</code>. A rule that would set aside more than its bound of one file stops the run.</p>')
    rules = table(["rule", "kind", "source", "rows set aside", "files", "largest share of a file", "bound", ""],
                  [[code(o["rule_id"]), o.get("rule") or "", code(o.get("source_id") or ""), fmt_int(o["rows"]),
                    fmt_int(o["files"]), f'{(o.get("worst_fraction") or 0):.1%}',
                    "none (blocks)" if o.get("max_fraction") is None else f'{o["max_fraction"]:.1%}',
                    tag("within bound" if o.get("within_bound") else "over bound: run stopped",
                        "ok" if o.get("within_bound") else "critical")] for o in per_rule], {3, 4},
                  empty="No rule set anything aside in the latest run.")
    listed = table(["rule", "file", "period", "row", "reason", "original values"],
                   [[code(r["rule_id"]), r["source_file"], r.get("period") or "", fmt_int(r["row"]), r["reason"],
                     code(str(r["original"])[:300])] for r in rows], {3},
                   empty="No rows are set aside right now.")
    return (h + "<h3>Latest run, per rule</h3>" + rules
            + f"<h3>Rows set aside now{' (first 50)' if len(rows) == 50 else ''}</h3>" + listed + "</section>")


def triage_card(records: list[dict]) -> str:
    """The evidence of the deterministic triage, newest first."""
    if not records:
        return ""
    rows = []
    for r in records:
        whole = r.get("whole_table") or {}
        cmp_ = {"table": (r.get("comparison") or {}).get("table", ""), **whole} if whole.get("rows_a") is not None else r.get("comparison") or {}
        proof = ("the whole table: " if whole.get("rows_a") is not None else "the file: ") * bool(cmp_) + (f'{fmt_int(cmp_.get("rows_a"))} = {_count(cmp_.get("rows_b") or 0, "row")} of '
                 f'{cmp_.get("table", "")}, identical' if cmp_.get("equal") else
                 (_count(cmp_.get("only_in_a") or 0, "row") + (" differs" if cmp_.get("only_in_a") == 1 else " differ") if cmp_ else ""))
        rows.append([r.get("period", ""), code(r.get("incident_id", "")), r.get("pipeline_id", ""),
                     Raw("<br>".join(e(f.get("check_id", "")) for f in r.get("findings") or [])),
                     tag("no change needed", "ok") if r.get("outcome") == "no_change" else tag("not triaged", "muted"),
                     r.get("why", ""), proof, Raw(f'<span class="nowrap">{e(fmt_ts(r.get("at")))}</span>')])
    return ('<section class="card"><h2>Triage</h2><p class="muted">Before any agent runs, the unpatched pipeline is '
            'run on the incident\'s data twice: as delivered, and read without the deviation the finding describes. '
            'If every check passes and both runs build the same table, the incident is closed as '
            '<b>no change needed</b> (informational, no proposal, no alert).</p>'
            + table(["period", "incident", "pipeline", "checks", "outcome", "why", "tables compared", "at"], rows)
            + "</section>")


def manage_card(pid: str, live: bool, generating: dict | None, has_dag: bool, prompt: str = "") -> str:
    """Replace and Remove: each opens a confirmation box first (two deliberate steps)."""
    if not live or not has_dag:
        return ""
    h = '<section class="card"><h2>Replace or remove</h2>'
    if generating:
        return h + (f'<p class="warn">A job is running (<a href="/jobs/{e(generating["job_id"])}">'
                    f'{e(generating["pipeline_id"])}</a>); try again after it finishes.</p></section>')
    replace = ('<details class="confirm"><summary class="btn">Replace&hellip;</summary><div class="confirm-box">'
               f'<p><b>Generate <code>{e(pid)}</code> anew</b> from the prompt below, on the same sources and '
               'table. The new version is staged and validated first; the current one keeps serving until the '
               'new one has passed and run in Airflow. If anything fails, nothing changes.</p>'
               f'<form method="post" action="/pipeline/{e(pid)}/replace">'
               f'<textarea name="prompt" rows="4" maxlength="4000">{e(prompt)}</textarea>'
               '<input type="hidden" name="confirm" value="replace">'
               '<button class="approve" type="submit">Confirm: replace this pipeline</button></form>'
               '</div></details>')
    remove = ('<details class="confirm"><summary class="btn reject">Remove&hellip;</summary><div class="confirm-box">'
              f'<p><b>This removes <code>{e(pid)}</code></b>: its DAG is paused and deleted in Airflow, '
              f'<code>pipelines/{e(pid)}/</code>, <code>pipelines/{e(pid)}_dag.py</code> and '
              f'<code>contracts/{e(pid)}.yaml</code> leave the workspace (kept in the job folder), and its table '
              'is dropped. The removal is recorded in the history.</p>'
              f'<form method="post" action="/pipeline/{e(pid)}/remove">'
              f'<label>Type <code>{e(pid)}</code> to confirm <input name="confirm_id" autocomplete="off"></label> '
              '<button class="reject" type="submit">Remove this pipeline</button></form>'
              '</div></details>')
    return h + replace + " " + remove + "</section>"


def render_pipelines(d: dict, contracts: list[dict], now=None, live: bool = False,
                     airflow: dict | None = None) -> str:
    links = Links(live, {p["pipeline_id"] for p in d["pipelines"]})
    checks = {c["pipeline_id"]: len(c["checks"]) for c in contracts}
    props: dict = {}
    for r in d.get("audit", []):
        props[r["pipeline_id"]] = props.get(r["pipeline_id"], 0) + 1
    open_by = d["incidents"].get("by_pipeline", {})
    rows = [[a(links.pipeline(p["pipeline_id"]), p["pipeline_id"]), f"v{p['version']}",
             Raw(", ".join(f"<code>{e(x)}</code>" for x in p["sources"]) or "&mdash;"), code(p["destination"]),
             checks.get(p["pipeline_id"], 0),
             loaded_cell(p["last_loaded_at"]),
             fmt_int(p["rows"]), open_by.get(p["pipeline_id"], 0), props.get(p["pipeline_id"], 0),
             airflow_cell(p["pipeline_id"], airflow),
             a(links.governance(p["pipeline_id"]), "contract")] for p in d["pipelines"]]
    body = heading("Pipelines", "One row per contract in <code>contracts/</code>.") + (
        '<section class="card">' + table(
            ["pipeline", "version", "sources", "destination", "checks", "last load", "rows", "open incidents",
             "proposals", "airflow", ""], rows, {4, 6, 7, 8}, empty="No manifests found.") + "</section>")
    return page("Pipelines", "pipelines", body, links, now)


STATE_CLASS = {"active": "ok", "warming up": "warn", "not applicable": "muted"}


def checks_card(status: dict | None) -> str:
    """Per source, each check family: active / warming up / not applicable, and why."""
    if not status:
        return ""
    if "error" in status:
        return ('<section class="card"><h2>Detection checks</h2>'
                f'<p class="muted">Contracts or thresholds do not load: {e(status["error"][:400])}</p></section>')
    parts = []
    for sid, rows in status.items():
        warming = sum(st == "warming up" for _, st, _ in rows)
        active = sum(st == "active" for _, st, _ in rows)
        summary = f"{active} active" + (f", {warming} warming up" if warming else "")
        cells = [[code(fam), Raw(f'<span class="{STATE_CLASS.get(st, "")}">{e(st)}</span>'), why]
                 for fam, st, why in rows]
        parts.append(f'<h3><code>{e(sid)}</code> <span class="muted">{e(summary)}</span></h3>'
                     + table(["family", "state", "reason"], cells))
    return ('<section class="card"><h2>Detection checks</h2>'
            '<p class="muted">From the contract, the values learned by <code>pa learn</code> and the '
            'thresholds. A family that needs history stays <b>warming up</b> until enough periods '
            'were learned.</p>' + "".join(parts) + "</section>")


def checks_said(declared: int, run: dict | None) -> str:
    """How many checks, the same on every part of the page: those the contract names, and those every
    load adds for the raw and the cleaned layer (dbt)."""
    added = sum(str(c.get("check_id") or "").startswith(("raw.", "cleaned.")) for c in (run or {}).get("checks") or [])
    return f"{declared} on the ready table and {added} on raw and cleaned: {declared + added} at a load" if added else str(declared)


def render_pipeline(pid: str, d: dict, contracts: list[dict], df: pd.DataFrame, now=None,
                    live: bool = False, airflow: dict | None = None, generating: dict | None = None,
                    has_dag: bool = True, check_status: dict | None = None, run: dict | None = None,
                    prompt: str = "", holds: dict | None = None, warehouse: Path | None = None,
                    tables: str = "") -> str | None:
    """Per-pipeline page, or None when `pid` is not a manifest."""
    p = next((x for x in d["pipelines"] if x["pipeline_id"] == pid), None)
    if p is None:
        return None
    links = Links(live, {x["pipeline_id"] for x in d["pipelines"]})
    c = next((x for x in contracts if x["pipeline_id"] == pid), None) or {"checks": [], "file": ""}
    op = _open(filter_incidents(df, {"pipeline": pid}))
    op = op.sort_values(["period", "severity"], ascending=[False, True]) if len(op) else op
    hist = [r for r in d.get("audit", []) if r["pipeline_id"] == pid]
    sources = ", ".join(f"<code>{e(x)}</code>" + (' <span class="muted">(shared: declared once in '
                                                    'contracts/shared/sources.yaml)</span>'
                                                    if x in p.get("shared", ()) else "")
                        for x in p["sources"]) or "&mdash;"
    mode = "incremental: a run replaces only the periods whose files changed" if p.get("load_mode") == "incremental" \
        else "full rebuild at every run"
    contract = ('<section class="card"><h2>Contract</h2><dl class="kv">'
                f'<dt>version</dt><dd>v{e(str(p["version"]))}</dd>'
                f'<dt>sources</dt><dd>{sources}</dd>'
                f'<dt>destination</dt><dd><code>{e(p["destination"] or "-")}</code></dd>'
                f'<dt>load mode</dt><dd>{e(mode)}</dd>'
                f'<dt>validation checks</dt><dd>{e(checks_said(len(c["checks"]), run))}</dd>'
                f'<dt>manifest</dt><dd><code>contracts/{e(c["file"])}</code></dd></dl>'
                f'<p><a href="{e(links.governance(pid))}">Full contract on Governance &rarr;</a></p></section>')
    load = ('<section class="card"><h2>Last load</h2><dl class="kv">'
            f'<dt>last load</dt><dd>{loaded_cell(p["last_loaded_at"])}</dd>'
            f'<dt>rows</dt><dd>{fmt_int(p["rows"])}</dd>'
            f'<dt>open incidents</dt><dd>{len(op)}</dd>'
            f'<dt>proposals</dt><dd>{len(hist)}</dd></dl>'
            + (f'<p class="muted">{e(p["note"])}</p>' if p["note"] else "") + "</section>")
    more = links.incidents(pipeline=pid)
    shown = op.head(MAX_INCIDENT_ROWS).to_dict("records")
    incidents = (f'<section class="card"><h2>Open incidents'
                 + (f' <a class="more" href="{e(more)}">filter in Incidents &rarr;</a>' if more else "") + "</h2>"
                 + table([h for h in INCIDENT_HEADERS if h != "pipeline"], incident_rows(shown, links, False),
                         empty="No open incidents for this pipeline.") + "</section>")
    history = ('<section class="card audit"><h2>Proposal history</h2>'
               + (audit_stats(summarize_audit(hist)) if hist else "")
               + audit_table(hist, links, empty="No proposals for this pipeline yet.") + "</section>")
    prov = ('<section class="card"><h2>Provenance</h2>'
            + provenance_html(d.get("provenance", {}).get(pid), links)
            + f'<p class="muted">Airflow DAG file: <code>pipelines/{e(pid)}_dag.py</code></p></section>')
    brief = str(p["brief"] or "").split("\n\n")[0]
    body = (heading(pid, e(brief) if brief else "")
            + f'<div class="grid two">{contract}{load}</div>'
            + holds_card(holds or {}, links, live, only=pid)
            + tables + run_card(run) + (quarantine_card(warehouse, pid, run) if warehouse else "") + airflow_card(pid, airflow, live, generating, has_dag) + prov + incidents
            + checks_card(check_status) + history + manage_card(pid, live, generating, has_dag, prompt))
    return page(pid, "pipelines", body, links, now)


# ------------------------------------------------------------------ incidents
def _filter_form(op_all: pd.DataFrame, filters: dict, pipelines: list[str], links: Links) -> str:
    if not links.live:
        chips = "".join(
            f'<a class="chip" href="{e(links.incidents(severity=s))}"'
            f'{" aria-current=page" if filters.get("severity") == s else ""}>{e(s)}</a>' for s in SEVERITIES)
        return (f'<div class="chips"><span class="muted">Severity:</span>{chips}</div>'
                '<p class="muted">Pipeline, source, family, period and state filters need the live server '
                '(<code>pa up</code>).</p>')
    options = {"severity": list(SEVERITIES),
               "pipeline": sorted(set(pipelines) | set(_vc(op_all, "pipeline_id"))),
               "source": sorted(_vc(op_all, "source_id")),
               "family": sorted(_vc(op_all, "check_family")),
               "period": sorted(_vc(op_all, "period"), reverse=True),
               "state": sorted(_vc(op_all, "status"))}
    fields = []
    for k in INCIDENT_FILTERS:
        vals = options[k]
        cur = filters.get(k, "")
        if cur and cur not in vals:
            vals = [cur] + vals
        opts = '<option value="">any</option>' + "".join(
            f'<option value="{e(v)}"{" selected" if v == cur else ""}>{e(v)}</option>' for v in vals)
        fields.append(f'<label>{e(FILTER_LABEL[k])}<select name="{k}">{opts}</select></label>')
    return (f'<form class="filters" method="get" action="/incidents">{"".join(fields)}'
            '<button class="secondary" type="submit">Apply</button></form>')


def _active_filters(filters: dict, links: Links) -> str:
    if not filters:
        return ""
    chips = []
    for k, v in filters.items():
        rest = {x: y for x, y in filters.items() if x != k}
        href = links.incidents(**rest)
        chips.append(f'<a class="chip" aria-current=page href="{e(href or links.incidents())}" '
                     f'title="remove this filter">{e(FILTER_LABEL[k])}: {e(v)} &times;</a>')
    return (f'<div class="chips"><span class="muted">Active filters:</span>{"".join(chips)}'
            f'<a href="{e(links.incidents())}">clear</a></div>')


def render_incidents(df: pd.DataFrame, filters: dict, pipelines: list[str], now=None, live: bool = False,
                     holds: dict | None = None, triage: list | None = None) -> str:
    links = Links(live, set(pipelines))
    op_all = _open(df)
    op = filter_incidents(op_all, filters)
    problems = []
    if filters.get("severity") and filters["severity"] not in SEVERITIES:
        problems.append(f"Unknown severity “{filters['severity']}” (use {', '.join(SEVERITIES)}).")
    op = op.sort_values(["period", "severity"], ascending=[False, True]) if len(op) else op
    closed = filter_incidents(df[df["status"] == RESOLVED] if len(df) else df, filters)
    closed = closed.sort_values(["updated_at", "period"], ascending=False).head(10) if len(closed) else closed

    def add(k):
        return lambda v: links.incidents(**{**filters, k: v})

    sev_counts = {s: int((op["severity"] == s).sum()) if len(op) else 0 for s in SEVERITIES}
    shown = op.head(MAX_INCIDENT_ROWS).to_dict("records")
    body = [heading("Incidents", f"{len(op_all)} open of {len(df)} recorded."),
            holds_card(holds or {}, links, live), decisions_card(shown, links, live),
            '<section class="card">', _filter_form(op_all, filters, pipelines, links),
            _active_filters(filters, links),
            "".join(f'<p class="warn">{e(x)}</p>' for x in problems), "</section>",
            '<div class="grid two">',
            f'<section class="card"><h2>By severity</h2>{bars(sev_counts if len(op) else {}, add("severity"), "No open incidents for this filter.")}</section>',
            f'<section class="card"><h2>By family</h2>{bars(dict(sorted(_vc(op, "check_family").items(), key=lambda kv: -kv[1])), add("family"), "No open incidents for this filter.")}</section>',
            "</div>",
            f'<section class="card"><h2>Open incidents <span class="more muted">{len(op)} matching'
            + (f", first {MAX_INCIDENT_ROWS} shown" if len(op) > MAX_INCIDENT_ROWS else "") + "</span></h2>",
            table(INCIDENT_HEADERS + ["detected"],
                  [r + [Raw(f'<span class="nowrap">{e(fmt_ts(x["detected_at"]))}</span>')]
                   for r, x in zip(incident_rows(shown, links), shown)],
                  empty="No open incidents for this filter."), "</section>",
            report_card(sorted(pipelines), live),
            '<section class="card"><h2>Recently resolved</h2>',
            table(["period", "state", "pipeline", "check", "why", "id"],
                  [[r["period"], state_tag(r), a(links.pipeline(r["pipeline_id"]), r["pipeline_id"]),
                    code(r["check_id"]), r.get("reason", ""), code(r["incident_id"])] for r in closed.to_dict("records")],
                  empty="Nothing resolved for this filter."), "</section>", triage_card(triage or [])]
    return page("Incidents", "incidents", "".join(body), links, now)


# ------------------------------------------------------------------ proposals
def render_proposals(audit: list[dict], status: str, pipelines: list[str], now=None, live: bool = False) -> str:
    links = Links(live, set(pipelines))
    counts: dict = {}
    for r in audit:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    chips = [f'<a class="chip" href="{e(links.proposals())}"{" aria-current=page" if not status else ""}>'
             f'all ({len(audit)})</a>']
    for k in sorted(counts):
        chips.append(f'<a class="chip" href="{e(links.proposals(k))}"{" aria-current=page" if k == status else ""}>'
                     f'<span class="{status_class(k)}">{e(k)}</span> ({counts[k]})</a>')
    rows = [r for r in audit if r["status"] == status] if status else audit
    empty = f"No proposals with status “{status}”." if status else "No proposals yet."
    body = (heading("Proposals", "Every healing proposal ever created, newest first. Same rows as the "
                    f'<a href="{e(links.governance())}">Governance</a> audit trail.')
            + f'<section class="card"><div class="chips">{"".join(chips)}</div>'
            + (f'<p><a href="{e(links.proposals())}">clear</a> the status filter.</p>' if status else "")
            + audit_stats(summarize_audit(rows)) + "</section>"
            + '<section class="card audit">' + audit_table(rows, links, empty=empty) + "</section>")
    return page("Proposals", "proposals", body, links, now)


# ------------------------------------------------------------------ dispatcher
def _q(query: dict, k: str) -> str:
    v = query.get(k) or ""
    return (v[0] if v else "") if isinstance(v, list) else v


def _kept(paths, name: str, fn, everything: bool = False):
    """What a page reads from the contracts and records, kept while none of the files it comes from
    has changed (their times; at most 5 minutes): re-parsing 100-odd contract files on every load
    made the pipeline page take 0.5-9 s (brief X1, speed). ``everything``: it also reads the records
    (incidents, runs, proposals), so any change there counts (ui/model.inputs). A button press
    clears it."""
    from . import health_data as HD
    from .ui import model as UM
    if everything:
        return _kept_behind(paths, name, fn)
    key = UM.folders_key(paths.manifests, paths.learned, paths.thresholds, paths.root and Path(paths.root) / "clock.yaml")
    return HD.cached(("page-kept", name, str(paths.manifests), key), fn, ttl=300.0)


_behind: dict = {}                      # (name, manifests) -> (monotonic time, inputs, generation, value)
_behind_busy: set = set()


def _kept_behind(paths, name: str, fn):
    """As the shared records (ui/model.world): when something it read has changed, the last
    gathering is shown at once (at most 5 minutes old) while a new one is gathered in the background;
    a button press (a new generation) makes the page wait for a fresh one."""
    import threading
    import time
    from . import health_data as HD
    from .ui import model as UM
    key = (name, str(paths.manifests))
    now_in, gen = UM.inputs(paths), HD.GENERATION[0]
    hit = _behind.get(key)

    def gather():
        seen, g = UM.inputs(paths), HD.GENERATION[0]
        v = fn()
        if HD.GENERATION[0] == g:
            _behind[key] = (time.monotonic(), seen, g, v)
        return v
    if hit is None or hit[2] != gen or time.monotonic() - hit[0] > 300:
        return gather()
    if hit[1] != now_in and key not in _behind_busy:
        _behind_busy.add(key)

        def run():
            try:
                gather()
            except Exception:                                 # noqa: BLE001  (the next page gathers itself)
                pass
            finally:
                _behind_busy.discard(key)
        threading.Thread(target=run, name=f"page-kept-{name}", daemon=True).start()
    return hit[3]


def _pipeline_ids(paths) -> list:
    """The pipelines' ids, from their contracts: what the links of a page need. Not load_pipelines,
    which also reads every table's row count and last load (on BigQuery a 2 s refresh of the run
    records, twice a page: the Business rules page took 4-7 s; brief X1, speed)."""
    return _kept(paths, "pipeline-ids", lambda: [m["pipeline_id"] for m in
                 (read_manifest(p) for p in sorted(Path(paths.manifests).glob("*.yaml"))) if m])


def route(paths: Paths, path: str, query: dict | None = None, live: bool = True, now: dt.datetime | None = None,
          flash: str = "", flash_error: bool = False,
          generating: dict | None = None, airflow: dict | None = None,
          runtime: dict | None = None) -> tuple[int, str]:
    """`airflow` is the cached status (StatusCache.get()); None in the static build."""
    """(status, html) for a logical path; unknown paths and pipeline ids give a 404 page."""
    query = query or {}
    path = urllib.parse.unquote(path.rstrip("/")) or "/"
    if live:        # the live server's other addresses (dashboard/ui/serve.py): the two technical pages
        # that moved, and the everyday pages that have an address of their own
        from .ui import serve as UI
        path = UI.MOVED.get(path, path)
        if path in ("/data", "/activity", "/settings") or path.startswith(("/data/", "/review/", "/evidence/")):
            new = UI.get(paths, path, query, False)
            if new is not None:
                return new[0], new[1]
    if path in ("/", "/index.html"):
        d = dict(_kept(paths, "assemble", lambda: assemble(paths), everything=True))
        try:                                              # F5: the one count of what needs a person (World.needs)
            from .ui import model as UM
            d["needs_you"] = len(UM.world(paths).cards)
        except Exception:                                 # noqa: BLE001
            d["needs_you"] = None
        return 200, render(d, now, live, flash, flash_error, generating, runtime)
    if path == "/health" or path.startswith("/health/"):
        from .health import route_health
        out = route_health(paths, path, query, live, now)
        return out if out is not None else (404, not_found(f"No page at {path}.", Links(live), now))
    if path == "/governance":
        from .policy import governance_card
        return 200, render_governance(assemble_governance(paths), now, live, open_pid=_q(query, "open"),
                                      extra=governance_card(paths.root or Path(paths.manifests).parent, live))
    if path == "/business":
        from .business import render_business
        return 200, render_business(paths, _pipeline_ids(paths), query, now, live)
    if path.startswith("/quarantine/"):
        from .setaside import render_set_aside
        pipes = _pipeline_ids(paths)
        pid = path[len("/quarantine/"):].strip("/")
        if pid not in pipes:
            return 404, not_found(f"No pipeline “{pid}”.", Links(live, set(pipes)))
        return 200, render_set_aside(paths, pid, pipes, now, live)
    if path == "/policy":
        from .policy import render_policy
        pipes = _pipeline_ids(paths)
        return 200, render_policy(paths, pipes, now, live)
    if path == "/handled" or path.startswith("/incident/"):
        from .handled import render_handled, render_incident
        pipes = _pipeline_ids(paths)
        if path == "/handled":
            return 200, render_handled(paths, query, pipes, now, live)
        html = render_incident(paths, path[len("/incident/"):], pipes, now, live)
        return (200, html) if html else (404, not_found(f"No incident “{path[len('/incident/'):]}”.", Links(live), now))
    if path == "/incidents":
        pipes = _pipeline_ids(paths)
        return 200, render_incidents(load_incidents(paths.incidents), parse_incident_filters(query), pipes, now, live,
                                     load_holds(paths), load_triage(paths))
    d = dict(_kept(paths, "assemble", lambda: assemble(paths), everything=True))
    pipes = [p["pipeline_id"] for p in d["pipelines"]]
    contracts = lambda: _kept(paths, "contracts", lambda: load_contracts(paths.manifests))   # noqa: E731
    if path == "/proposals":
        return 200, render_proposals(d["audit"], _q(query, "status").strip(), pipes, now, live)
    if path == "/pipelines":
        return 200, render_pipelines(d, contracts(), now, live, airflow)
    if path.startswith("/pipeline/"):
        pid = path[len("/pipeline/"):]
        has_dag = (paths.pipelines_dir / f"{pid}_dag.py").is_file()
        prompt = ((d.get("provenance") or {}).get(pid) or {}).get("prompt") or ""
        html = render_pipeline(pid, d, contracts(), load_incidents(paths.incidents), now, live,
                               airflow, generating, has_dag,
                               _kept(paths, f"checks:{pid}", lambda: load_check_status(paths, pid)),
                               latest_run(paths.warehouse, pid), prompt, load_holds(paths), paths.warehouse,
                               tables_card(paths.root, pid))
        if html is not None:
            return 200, html
        return 404, not_found(f"No pipeline “{pid}”. Known pipelines: {', '.join(pipes) or 'none'}.",
                              Links(live), now)
    return 404, not_found(f"No page at {path}.", Links(live), now)


def static_routes(paths: Paths) -> dict[str, tuple[str, dict]]:
    """{file name: (logical path, query)} for every page that can be static."""
    d = assemble(paths)
    out = {"index.html": ("/", {}), "pipelines.html": ("/pipelines", {}), "incidents.html": ("/incidents", {}),
           "proposals.html": ("/proposals", {}), "governance.html": ("/governance", {}),
           "handled.html": ("/handled", {"show": ["all"]}), "policy.html": ("/policy", {}), "business.html": ("/business", {"show": ["all"]}),
           "health.html": ("/health/ingestion", {}), "health-storage.html": ("/health/storage", {}),
           "health-quality.html": ("/health/quality", {}), "health-querying.html": ("/health/querying", {})}
    for p in d["pipelines"]:
        out[f"pipeline-{static_name(p['pipeline_id'])}.html"] = (f"/pipeline/{p['pipeline_id']}", {})
    for s in SEVERITIES:
        out[f"incidents-{static_name(s)}.html"] = ("/incidents", {"severity": s})
    for s in sorted({r["status"] for r in d["audit"]} | {"READY_FOR_APPROVAL"}):
        out[f"proposals-{static_name(s)}.html"] = ("/proposals", {"status": s})
    return out


def build_site(paths: Paths, now: dt.datetime | None = None) -> list[Path]:
    paths.site.mkdir(parents=True, exist_ok=True)
    written = []
    for name, (path, query) in static_routes(paths).items():
        _, html = route(paths, path, query, live=False, now=now)
        out = paths.site / name
        out.write_text(html)
        written.append(out)
    return written
