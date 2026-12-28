"""/quarantine/<pipeline>: the rows a pipeline's rules set aside, in plain language, with the two
decisions a person has per rule: the rows are bad (they stay out) or real (they are loaded)."""
from __future__ import annotations

import json
from html import escape as e
from pathlib import Path

from .. import setaside as Q
from .. import state as S
from .data import Paths
from .layout import Links, Raw, fmt_ts, heading, page, table, tag


def _original(text) -> Raw:
    try:
        v = json.loads(text)
        text = ", ".join(f"{k}: {v[k]}" for k in v) if isinstance(v, dict) else str(text)
    except (TypeError, ValueError):
        pass
    return Raw(f'<span class="muted">{e(str(text)[:300])}</span>')


def _decided(paths: Paths, pid: str, rid: str) -> dict | None:
    rows = S.read_only(paths.incidents, "SELECT value FROM meta WHERE key=?", (f"{Q.DECIDED}{pid}:{rid}",))
    try:
        return json.loads(rows[0]["value"]) if rows else None
    except (ValueError, KeyError, IndexError):
        return None


def render_set_aside(paths: Paths, pid: str, pipelines: list, now=None, live: bool = True) -> str:
    links = Links(live, set(pipelines))
    hist = [h for h in Q.history(paths.warehouse) if h["pipeline_id"] == pid]
    current = {r["rule_id"]: r for r in Q.now(paths.warehouse, pid)}
    rules = Q.contract_rules(paths.manifests, pid)
    ids = sorted(set(current) | {h["rule_id"] for h in hist if int(h["rows"] or 0) > 0} | set(rules))
    cards = []
    for rid in ids:
        rule = rules.get(rid) or {"rule": (current.get(rid) or {}).get("rule")}
        mine = [h for h in hist if h["rule_id"] == rid]
        n = int((current.get(rid) or {}).get("rows") or 0)
        first = next((h for h in mine if int(h["rows"] or 0) > 0), None)
        d = _decided(paths, pid, rid)
        named = rule.get("rule") == "named"                # a person chose these rows: nothing is left to look at
        if rid not in rules:
            status = tag("rule removed: the rows load again", "ok")
        elif d and d.get("decision") == "bad":
            status = tag("confirmed bad", "ok")
        elif named and n:
            status = tag("left out by a person's decision", "ok")
        elif n:
            status = tag("waiting for you to look", "warn")
        else:
            status = tag("nothing set aside now", "muted")
        said = ""
        if d:
            said = (f'<p class="muted">{"Confirmed bad" if d.get("decision") == "bad" else "Released as real"} by '
                    f'{e(str(d.get("by") or "someone"))} on {e(fmt_ts(d.get("at")))}'
                    + (f': “{e(str(d["note"]))}”' if d.get("note") else "") + "</p>")
        share = rule.get("max_fraction")
        facts = (f'<dl class="kv plain"><dt>What is kept out</dt><dd>{e(Q.means(rule).capitalize())}.</dd>'
                 f'<dt>Set aside now</dt><dd><b>{n:,}</b> row(s)'
                 + (f', first on {e(fmt_ts(first["at"]))}' if first else "") + "</dd>"
                 + (f'<dt>Safety limit</dt><dd>If one file ever holds more than {float(share):.0%} such rows, the load '
                    'stops instead of setting them aside.</dd>' if isinstance(share, (int, float)) and not named else "")
                 + "</dl>")
        runs = table(["load finished", "rows set aside by this rule"],
                     [[fmt_ts(h["at"]), f'{int(h["rows"] or 0):,}'] for h in reversed(mine[-8:])], num={1},
                     empty="No load has used this rule yet.")
        sample = Q.rows(paths.warehouse, pid, rid, 12)
        rows_t = (table(["why", "file", "row", "the row as delivered"],
                        [[r["reason"], Raw(f'<code>{e(str(r["source_file"]))}</code>'), r["row"] + 1 if named else r["row"], _original(r["original"])]
                         for r in sample], num={2})
                  + (f'<p><a href="/health/quarantine?pipeline={e(pid)}&rule={e(rid)}">All rows of this rule &rarr;</a></p>'
                     if live and n > len(sample) else "")) if sample else ""
        acts = ""
        if live and rid in rules:
            def form(action, label, text, placeholder, required, cls):
                return (f'<details class="confirm"><summary class="btn {cls}">{label}&hellip;</summary>'
                        f'<div class="confirm-box"><p>{text}</p><form method="post" action="/set-aside">'
                        f'<input type="hidden" name="pipeline_id" value="{e(pid)}">'
                        f'<input type="hidden" name="rule_id" value="{e(rid)}">'
                        f'<input type="hidden" name="action" value="{action}">'
                        f'<textarea name="note" placeholder="{e(placeholder)}"{" required" if required else ""}></textarea>'
                        f'<button class="{cls}" type="submit">{label}</button></form></div></details>')
            acts = '<div class="actions">' + form(
                "real", "Take these rows in again", "<b>The rule is removed</b> from the pipeline's contract (checked on all "
                "the data first) and the rows are loaded with the next run, into this table. Refused, with the reason, if "
                "a check of the pipeline rejects them.", "Why (required)", True, "approve") + "</div>" if named else (
                '<div class="actions">' + form(
                "bad", "These rows are bad", "They stay out of the table, and rows like them will be set aside in "
                "future loads too. Recorded with your name.", "Why (optional)", False, "secondary") + form(
                "real", "These rows are real", "<b>The rule is removed</b> from the pipeline's contract (checked on all "
                "the data first) and the rows are loaded with the next run. Refused, with the reason, if another check "
                "of the pipeline rejects them.", "Your statement: why the values are real (required)", True,
                "approve") + "</div>")
        cards.append(f'<section class="card"><h2>{e(Q.means(rule).capitalize())} {status}</h2>'
                     f'<p class="sub">Rule <code>{e(rid)}</code> on {e(str(rule.get("source") or (current.get(rid) or {}).get("source_id") or ""))}'
                     f'{": " + e(str(rule["description"])) if rule.get("description") else ""}</p>'
                     + facts + said + acts + ("<h3>The rows</h3>" + rows_t if rows_t else "") + "<h3>Load by load</h3>" + runs
                     + "</section>")
    body = (heading(f"Rows set aside: {pid}",
                    "Rows a rule keeps out of the table. They are not lost: each is kept as delivered, with the reason. "
                    "You decide whether they are bad or real.")
            + ("".join(cards) or '<section class="card"><p class="empty">This pipeline has no rule that sets rows aside, '
                                 'and nothing is set aside.</p></section>'))
    return page(f"Rows set aside: {pid}", "handled", body, links, now)
