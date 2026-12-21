"""Pages that keep the system from doing anything quietly:

    /handled            the "handled automatically" feed (pipeline_agent/feed.py): what the system
                        ended or only recorded without a person, in plain language, each entry
                        with its evidence one click away, an acknowledgement, and "treat this
                        differently"
    /incident/<id>      one incident for a person: what was seen, what was done, what it means,
                        what they can do; then the evidence and the full history
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

import datetime as dt
import json
from html import escape as e

from .. import feed as F
from .. import plain as P
from ..state import read_only
from .data import Paths
from .layout import Links, Raw, a, code, fmt_ts, heading, not_found, page, table, tag

OVERVIEW_ROWS = 5


def _where(x: dict, links: Links) -> str:
    bits = [a(links.pipeline(x["pipeline_id"]), x["pipeline_id"])]
    if x.get("source_id"):
        bits.append(e(x["source_id"]))
    if x.get("period") and x["period"] != "-":
        bits.append(e(str(x["period"])))
    return " &middot; ".join(str(b) for b in bits)


def entry_html(x: dict, links: Links, live: bool, back: str = "/handled") -> str:
    acked = x["acknowledged"]
    actions = ""
    if live:
        forms = []
        if not acked:
            forms.append('<form method="post" action="/feed/ack">'
                         f'<input type="hidden" name="key" value="{e(x["key"])}">'
                         f'<input type="hidden" name="back" value="{e(back)}">'
                         '<button class="secondary" type="submit">I have seen this</button></form>')
        if x.get("can_treat"):
            forms.append(
                '<details class="confirm"><summary class="btn secondary">Treat this differently&hellip;</summary>'
                '<div class="confirm-box"><p>Say what you want instead. The system looks at it again with your '
                'instruction and comes back with a proposal for you to approve, or tells you why it cannot be done. '
                'From then on only you close it.</p>'
                '<form method="post" action="/feed/treat">'
                f'<input type="hidden" name="incident_id" value="{e(x["incident_id"])}">'
                '<textarea name="instruction" required placeholder="What you want instead, in your words"></textarea>'
                '<button class="secondary" type="submit">Send back with this instruction</button></form></div></details>')
        actions = f'<div class="actions">{"".join(forms)}</div>' if forms else ""
    seen_by = (f'<span class="muted">seen by {e(acked["by"] or "someone")} {e(fmt_ts(acked["at"]))}</span>'
               if acked else tag("not looked at yet", "warn"))
    return ('<div class="decision entry"><div class="what">'
            f'<b>{e(x["title"])}</b> {tag(x["kind"], "muted")} <span>{_where(x, links)}</span> '
            f'<span class="muted nowrap">{e(fmt_ts(x["at"]))}</span> {seen_by}</div>'
            f'<dl class="kv plain"><dt>What was seen</dt><dd>{e(x["seen"])}</dd>'
            f'<dt>Why nothing more was done</dt><dd>{e(x["why"])}</dd>'
            f'<dt>What it means for the data</dt><dd>{e(x["effect"])}</dd></dl>'
            + (f'<p><a href="{e(x["link"])}">See the evidence &rarr;</a></p>' if live and x.get("link") else "")
            + actions + "</div>")


def overview_card(items: list, links: Links, live: bool) -> str:
    """The feed on the Overview: how many entries nobody has looked at, and the newest of them."""
    new = F.unacknowledged(items)
    more = f'<a class="more" href="{e(links.handled())}">everything handled automatically &rarr;</a>'
    head = f'<section class="card feed"><h2>Handled automatically {more}</h2>'
    if not items:
        return head + ('<p class="empty">Nothing has been handled without a person so far.</p></section>')
    sub = (f'<p class="sub"><b>{len(new)}</b> of {len(items)} have not been looked at by anyone yet. '
           'Each one says what was seen, why nothing more was done, and what it means for the data.</p>' if new else
           f'<p class="sub">All {len(items)} have been looked at.</p>')
    return head + sub + "".join(entry_html(x, links, live, back="/") for x in new[:OVERVIEW_ROWS]) + (
        f'<p class="muted">{len(new) - OVERVIEW_ROWS} more not looked at yet.</p>' if len(new) > OVERVIEW_ROWS else ""
    ) + "</section>"


def render_handled(paths: Paths, query: dict, pipelines: list, now=None, live: bool = True) -> str:
    links = Links(live, set(pipelines))
    items = F.entries(paths.incidents, paths.warehouse)
    show = (query.get("show") or ["new"])[0] if live else "all"
    new = F.unacknowledged(items)
    shown = items if show == "all" else new
    chips = "".join(f'<a class="chip" href="/handled?show={k}"{" aria-current=page" if show == k else ""}>{e(label)}</a>'
                    for k, label in (("new", f"not looked at yet ({len(new)})"), ("all", f"everything ({len(items)})")))
    ack_all = ('<form method="post" action="/feed/ack"><input type="hidden" name="key" value="*">'
               '<input type="hidden" name="back" value="/handled">'
               f'<button class="secondary" type="submit">I have seen all {len(new)}</button></form>'
               if live and len(new) > 1 else "")
    body = (heading("Handled automatically",
                    "Everything the system dealt with by itself. Nothing here needed you, but nothing is hidden: "
                    "look, and say so if you want something treated differently.")
            + f'<section class="card">{f"""<div class="chips">{chips}</div>""" if live else ""}{ack_all}'
            + ("".join(entry_html(x, links, live) for x in shown)
               or '<p class="empty">Nothing here.</p>') + "</section>")
    return page("Handled automatically", "handled", body, links, now)


def _pretty(v) -> str:
    return json.dumps(v, indent=1, default=str, ensure_ascii=False)


def render_incident(paths: Paths, iid: str, pipelines: list, now=None, live: bool = True) -> str | None:
    rows = read_only(paths.incidents, "SELECT * FROM incidents WHERE incident_id=?", (iid,))
    if not rows:
        return None
    inc = rows[0]
    links = Links(live, set(pipelines))
    events = read_only(paths.incidents, "SELECT * FROM events WHERE incident_id=? ORDER BY id", (iid,))
    quiet = F.is_quiet(inc)
    why, effect = P.handled(inc) if quiet else ("", "")
    ev = F.evidence(inc)
    summary = ('<section class="card"><dl class="kv plain">'
               f'<dt>What was seen</dt><dd>{e(P.seen(inc))}</dd>'
               f'<dt>Where</dt><dd>{_where(inc, links)}</dd>'
               f'<dt>Where it stands</dt><dd>{e(P.state(inc))}</dd>'
               + (f'<dt>Why nothing more was done</dt><dd>{e(why)}</dd>'
                  f'<dt>What it means for the data</dt><dd>{e(effect)}</dd>' if quiet else
                  f'<dt>Latest</dt><dd>{e(str(inc.get("reason") or ""))}</dd>')
               + "</dl>"
               + (f'<p><a href="/handled?show=all">Back to everything handled automatically</a></p>' if quiet and live else "")
               + "</section>")
    triage = [r for r in _triage(paths, iid)]
    tri = ""
    if triage:
        r = triage[0]
        cmp_ = r.get("comparison") or {}
        tri = ('<section class="card"><h2>The check the system ran</h2>'
               f'<p>{e(str(r.get("why") or ""))}</p>'
               + (f'<p class="muted">Table {e(str(cmp_.get("table", "")))}: {_count(cmp_.get("rows_a"), 'row')} loaded as '
                  f'delivered, {cmp_.get("rows_b")} with the deviation taken out; '
                  f'{"identical" if cmp_.get("equal") else "different"}.</p>' if cmp_ else "") + "</section>")
    evidence = ('<section class="card"><h2>Evidence</h2>'
                f'<h3>Files</h3><p>{", ".join(str(code(f)) for f in (ev.get("affected_files") or [])) or "none"}</p>'
                f'<details><summary>What was expected</summary><pre class="diff">{e(_pretty(ev.get("expected")))}</pre></details>'
                f'<details open><summary>What was found</summary><pre class="diff">{e(_pretty(ev.get("observed")))}</pre></details>'
                f'<p class="muted">Check <code>{e(inc["check_id"])}</code> &middot; incident <code>{e(iid)}</code>'
                + (f' &middot; proposal <code>{e(inc["proposal_id"])}</code>' if inc.get("proposal_id") else "")
                + "</p></section>")
    history = ('<section class="card"><h2>Everything that happened</h2>'
               + table(["when", "what happened"],
                       [[Raw(f'<span class="nowrap">{e(fmt_ts(x["at"]))}</span>'), x["reason"] or x["to_status"]]
                        for x in events], empty="Nothing recorded.") + "</section>")
    body = heading(P.name(inc["check_id"]), e(P.where(inc))) + summary + tri + evidence + history
    return page(P.name(inc["check_id"]), "handled" if quiet else "incidents", body, links, now)


def _triage(paths: Paths, iid: str) -> list:
    from pathlib import Path
    d = Path(paths.proposals).parent / "_triage"
    out = []
    for p in sorted(d.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True) if d.is_dir() else []:
        try:
            rec = json.loads(p.read_text())
        except (OSError, ValueError):
            continue
        ids = {rec.get("incident_id")} | {f.get("incident_id") for f in rec.get("findings") or []}
        if iid in ids:
            out.append(rec)
    return out
