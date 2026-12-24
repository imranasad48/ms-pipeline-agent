"""/policy: the business sets how each kind of finding is treated (pipeline_agent/treatment.py).

Plain language: one row per kind of finding, with what it is, how it is treated now and a choice;
exceptions for one source or one column; the history of every change (who, when, what).
"""
from __future__ import annotations

from html import escape as e

from .. import treatment as T
from .data import Paths
from .layout import Links, Raw, fmt_ts, heading, page, table, tag


def informational(paths: Paths) -> set:
    """The kinds this workspace's detection raises for information only."""
    from pathlib import Path
    try:
        from ..detection import config as C
        base = Path(paths.manifests).parent
        cfg = C.load_config(learned=paths.learned or base / "learned",
                            thresholds=paths.thresholds or base / "thresholds.yaml")
        return {k for k in T.kinds() if C.resolve_severity(cfg, k) == "info"}
    except Exception:                                                 # noqa: BLE001  (no config: no such kinds)
        return set()


def _options(current: str, can_quarantine: bool, choices=None) -> str:
    """The treatments a kind can have (``choices``; every one when None)."""
    return "".join(
        f'<option value="{t}"{" selected" if t == current else ""}'
        f'{" disabled" if (t == T.QUARANTINE and not can_quarantine) or (choices is not None and t not in choices) else ""}'
        f'>{e(T.LABEL[t])}</option>'
        for t in T.TREATMENTS)


def policy_summary(root) -> dict:
    """What Governance shows: the policy now, and every change."""
    try:
        pol, err = T.load(root), ""
    except T.PolicyError as ex:
        pol, err = T.Policy(), str(ex)
    return {"policy": pol, "error": err, "history": T.history(root)}


def history_table(hist: list, limit: int = 50) -> str:
    return table(["when", "who", "through", "what changed", "policy version"],
                 [[Raw(f'<span class="nowrap">{e(fmt_ts(h.get("at")))}</span>'), h.get("by", ""), h.get("via", ""),
                   h.get("change", ""), h.get("version", "")] for h in hist[:limit]],
                 empty="The policy has never been changed: every kind of finding has its default treatment.")


def governance_card(root, live: bool) -> str:
    s = policy_summary(root)
    pol = s["policy"]
    own = [[T.P.KINDS[k][0], T.LABEL[t], "every source"] for k, t in sorted(pol.kinds.items())]
    own += [[T.P.KINDS[o["kind"]][0], T.LABEL[o["treatment"]]
             + (f" (at most {o['max_fraction']:.0%} of one file)" if o.get("max_fraction") else ""),
             ", ".join(x for x in (o.get("source", ""), o.get("column", "")) if x)] for o in pol.overrides]
    return ('<section class="card"><h2>Treatment policy'
            + (' <a class="more" href="/policy">change it &rarr;</a>' if live else "") + "</h2>"
            '<p class="sub">How each kind of finding is treated is a decision of the business. What the system does '
            'under this policy is logged as the decision of the person who set it.</p>'
            + (f'<p class="warn">The policy file is not valid, so the defaults apply: {e(s["error"])}</p>' if s["error"] else "")
            + "<h3>What differs from the defaults now</h3>"
            + table(["kind of finding", "treatment", "applies to"], own, empty="Nothing: every kind has its default treatment.")
            + "<h3>Every change</h3>" + history_table(s["history"]) + "</section>")


def render_policy(paths: Paths, pipelines: list, now=None, live: bool = True) -> str:
    links = Links(live, set(pipelines))
    from pathlib import Path
    root = paths.root or Path(paths.manifests).parent
    s = policy_summary(root)
    pol: T.Policy = s["policy"]
    sources = T.workspace_sources(paths.manifests)
    rows = []
    for r in pol.table(informational(paths)):
        state = tag("your choice", "info") if r["set"] else Raw('<span class="muted">default</span>')
        choose = (f'<form class="inline rowform" method="post" action="/policy/set">'
                  f'<input type="hidden" name="kind" value="{e(r["kind"])}">'
                  f'<select name="treatment">{_options(r["treatment"], r["can_quarantine"], r["choices"])}</select>'
                  '<button class="secondary" type="submit">Save</button></form>') if live else e(T.LABEL[r["treatment"]])
        rows.append([Raw(f'<b>{e(r["name"])}</b><br><span class="muted">{e(r["seen"])}</span>'), Raw(choose), state,
                     Raw(f'<span class="muted">{e(T.LABEL[r["default"]])}</span>')])
    try:
        from .. import workspace as W
        ws = W.load(root)
    except Exception:                                                  # noqa: BLE001  (a folder of records without its workspace)
        ws = None
    legend = "".join(f"<dt>{e(T.LABEL[t])}</dt><dd>{e(T.means(t, ws))}</dd>" for t in T.TREATMENTS)
    ov_rows = []
    for o in pol.overrides:
        rm = (f'<form class="inline" method="post" action="/policy/unset">'
              f'<input type="hidden" name="kind" value="{e(o["kind"])}">'
              f'<input type="hidden" name="source" value="{e(o.get("source", ""))}">'
              f'<input type="hidden" name="column" value="{e(o.get("column", ""))}">'
              '<button class="secondary" type="submit">Remove</button></form>') if live else ""
        ov_rows.append([T.P.KINDS[o["kind"]][0], o.get("source", "any source"), o.get("column", "any column"),
                        T.LABEL[o["treatment"]] + (f" (at most {o['max_fraction']:.0%} of one file)"
                                                   if o.get("max_fraction") else ""), Raw(rm)])
    kind_opts = "".join(f'<option value="{e(k)}">{e(T.P.KINDS[k][0])}</option>' for k in T.kinds())
    src_opts = '<option value="">any source or table</option>' + "".join(f'<option value="{e(x)}">{e(x)}</option>' for x in sorted(sources))
    add = ('<form class="filters" method="post" action="/policy/set">'
           f'<label>kind of finding<select name="kind">{kind_opts}</select></label>'
           f'<label>source<select name="source">{src_opts}</select></label>'
           '<label>column (optional)<input type="text" name="column" placeholder="a column of that source"></label>'
           f'<label>treatment<select name="treatment">{_options(T.ASK, True)}</select></label>'
           '<label>largest share of one file (%), for setting rows aside'
           '<input type="text" name="max_percent" placeholder="5"></label>'
           '<button class="secondary" type="submit">Add exception</button></form>') if live else ""
    rows_form = ('<form class="filters" method="post" action="/policy/rows">'
                 '<label>Tell me when one load sets aside this many rows (or more) by one rule'
                 f'<input type="text" name="rows" value="{pol.quarantine_notify_rows}"></label>'
                 '<button class="secondary" type="submit">Save</button></form>') if live else (
        f"<p>You are told when one load sets aside {pol.quarantine_notify_rows:,} rows or more by one rule.</p>")
    body = (heading("Treatment policy",
                    "Whether a finding matters is your decision, not the system's. Choose, for each kind of finding, "
                    "what should happen. The system still checks what it can and shows you the evidence; the policy "
                    "decides what is done.")
            + (f'<section class="card notice err">The policy file is not valid, so the defaults apply until it is '
               f'fixed: {e(s["error"])}</section>' if s["error"] else "")
            + f'<section class="card"><h2>What each treatment means</h2><dl class="kv plain">{legend}</dl></section>'
            + '<section class="card"><h2>Every kind of finding</h2>'
            + table(["what is found", "what happens", "", "default"], rows)
            + '<p class="muted">Problems with a load itself (a failed run, a missing table) are not in this list: '
              'you are always told about those at once.</p></section>'
            + '<section class="card"><h2>Exceptions for one source or one column</h2>'
              '<p class="sub">The most specific choice wins: a source and a column, then a source, then a column, '
              'then the kind.</p>'
            + table(["kind of finding", "source", "column", "treatment", ""], ov_rows, empty="No exceptions.") + add
            + "</section>"
            + f'<section class="card"><h2>Rows that are set aside</h2>{rows_form}'
              '<p class="muted">You are also told the first time a rule sets rows aside.</p></section>'
            + f'<section class="card"><h2>Every change to this policy</h2>'
              f'<p class="sub">Version {pol.version}'
            + (f", last changed by {e(pol.changed_by)} on {e(fmt_ts(pol.changed_at))}" if pol.changed_by else "")
            + f".</p>{history_table(s['history'])}</section>")
    return page("Treatment policy", "policy", body, links, now)
