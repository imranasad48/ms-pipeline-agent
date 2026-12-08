"""/business: business alerts (real-world events in correctly loaded data) and the rules that raise
them. Kept apart from data incidents on purpose: nothing here is a data error, nothing is healed
or changed, and only a person closes an alert."""
from __future__ import annotations

from html import escape as e
from pathlib import Path

from .. import business as B
from .. import clock as CK
from .data import Paths
from .layout import Links, Raw, fmt_ts, heading, page, table, tag

FIRST_SHOWN = 20          # with every rule mixed: the newest few; one rule chosen: MAX_SHOWN
MAX_SHOWN = 60


def root_of(paths: Paths) -> Path:
    return Path(paths.root) if paths.root else Path(paths.manifests).parent


def summary(paths: Paths) -> dict:
    """For the Overview: how many business alerts are open, and of how many rules."""
    c = B.counts(paths.incidents)
    try:
        rules = B.load(root_of(paths))["rules"]
    except B.RuleError:
        rules = []
    return {"open": int(c.get("open", 0)), "closed": int(c.get("closed", 0)), "rules": len(rules)}


def _entity(a: dict) -> str:
    return ", ".join(f"{str(k).replace('_', ' ')} {v}" for k, v in (a.get("entity") or {}).items())


def _alert(a: dict, live: bool) -> str:
    where = " &middot; ".join(x for x in (e(_entity(a)), e(a.get("day") or "")) if x)
    note = ("" if a.get("present") else ' <span class="muted">(the rows are no longer in the loaded data)</span>') + (
        ' <span class="muted">(already in the data when the rule was added)</span>' if a.get("existing") else "")
    act = ""
    if live and a["status"] == "open":
        act = ('<div class="actions"><details class="confirm"><summary class="btn secondary">Close&hellip;</summary>'
               '<div class="confirm-box"><p>Closing records that you have dealt with it. Nothing in the data is '
               'changed. Recorded with your name.</p><form method="post" action="/business/close">'
               f'<input type="hidden" name="alert_id" value="{e(a["alert_id"])}">'
               '<textarea name="note" placeholder="What was done about it (optional)"></textarea>'
               '<button class="secondary" type="submit">Close</button></form></div></details></div>')
    closed = (f'<span class="muted">closed by {e(str(a.get("closed_by") or ""))} {e(fmt_ts(a.get("closed_at")))}'
              + (f': “{e(str(a["note"]))}”' if a.get("note") else "") + "</span>") if a["status"] == "closed" else ""
    return (f'<div class="decision entry"><div class="what">{tag("business alert", "business")} '
            f'<b>{e(a["rule_name"])}</b> <span>{where}</span>{note} {closed}</div>'
            f'<p>{e(a["message"])}</p>' + act + "</div>")


def overview_card(s: dict, links: Links) -> str:
    if not s.get("rules") and not s.get("open"):
        return ""
    newest = s.get("newest") or []
    return ('<section class="card business"><h2>Business alerts '
            f'<a class="more" href="{e(links.business())}">all business alerts and rules &rarr;</a></h2>'
            f'<p class="sub"><b>{s["open"]:,}</b> open. These are events in the real world that the data reports '
            'correctly (not data errors): nothing was changed, and only you close them.</p>'
            + "".join(_alert(a, False) for a in newest) + "</section>")


def _rule_form(tables: dict) -> str:
    topts = "".join(f'<option value="{e(t)}">{e(t)}</option>' for t in sorted(tables))
    kopts = "".join(f'<option value="{k}">{e(B.KIND_LABEL[k])}</option>' for k in B.KINDS)
    tropts = "".join(f'<option value="{t}">{e(B.TREATMENT_LABEL[t])}</option>' for t in B.TREATMENTS)
    cols = "".join(f"<li><b>{e(t)}</b>: {e(', '.join(c))}</li>" for t, c in sorted(tables.items()))
    return ('<details class="card"><summary>Add or change a rule</summary>'
            '<p class="muted">The rule is checked against the loaded data before it is saved, and you are told how '
            'much it matches right now. Use the id of an existing rule to change it.</p>'
            '<form class="filters" method="post" action="/business/rule">'
            '<label>id (short, no spaces)<input type="text" name="id" required placeholder="cold_room_too_warm"></label>'
            '<label class="wide">name<input type="text" name="name" required placeholder="Cold room warmer than allowed"></label>'
            f'<label>what kind of rule<select name="kind">{kopts}</select></label>'
            f'<label>table<select name="table">{topts}</select></label>'
            '<label>the column that is watched (value, time or date)<input type="text" name="column" required></label>'
            '<label>a value: above or below the limit<select name="direction"><option value="above">above</option>'
            '<option value="below">below</option></select></label>'
            '<label>compared with: a fixed number<input type="text" name="value" placeholder="8"></label>'
            '<label>or with a column<input type="text" name="other_column" placeholder="max_temp_c"></label>'
            '<label>of another table (optional)<input type="text" name="other_table"></label>'
            '<label>matched on (this=that, &hellip;)<input type="text" name="match" placeholder="zone_id=zone_id"></label>'
            '<label>a time: allowance<input type="text" name="allowance" placeholder="0, 30m, 6h, 2d"></label>'
            '<label>a date in the past: compared with<input type="text" name="relative_to" placeholder="clock (today) or a date column"></label>'
            '<label class="wide">only while (one per line: status=open, qty&gt;0, type in a|b, note empty)'
            '<textarea name="when"></textarea></label>'
            '<label>one alert per (columns)<input type="text" name="per" placeholder="zone_id"></label>'
            '<label>the day it happened (column)<input type="text" name="date"></label>'
            '<label class="wide">message ({rows}, {worst}, {limit}, {day} and the columns above are filled in)'
            '<textarea name="message" required></textarea></label>'
            f'<label>when it happens<select name="treatment">{tropts}</select></label>'
            '<button class="secondary" type="submit">Check against the data and save</button></form>'
            f'<details><summary class="muted">The loaded tables and their columns</summary><ul>{cols}</ul></details>'
            "</details>")


def render_business(paths: Paths, pipelines: list, query: dict | None = None, now=None, live: bool = True) -> str:
    links = Links(live, set(pipelines))
    root = root_of(paths)
    q = {k: (v[0] if isinstance(v, list) else v) for k, v in (query or {}).items()}
    try:
        doc, err = B.load(root), ""
    except B.RuleError as ex:
        doc, err = {"version": 0, "rules": []}, str(ex)
    show = q.get("show") or "open"
    rule = q.get("rule") or ""
    items = B.alerts(paths.incidents, status="" if show == "all" else show, rule_id=rule, limit=2000)
    c = B.counts(paths.incidents)
    per_rule: dict = {}
    for a in B.alerts(paths.incidents, status="open", limit=100000):
        per_rule[a["rule_id"]] = per_rule.get(a["rule_id"], 0) + 1
    tables = {}
    try:
        con = B._open_ro(paths.warehouse)
        try:
            tables = B._schema(con)
        finally:
            con.close()
    except Exception:                                                 # noqa: BLE001  (no warehouse yet)
        tables = {}
    rule_rows = []
    for r in doc["rules"]:
        acts = ""
        if live:
            acts = (f'<form class="inline" method="post" action="/business/close">'
                    f'<input type="hidden" name="rule_id" value="{e(r["id"])}">'
                    '<button class="secondary" type="submit">Close all its open alerts</button></form>'
                    f'<form class="inline" method="post" action="/business/remove">'
                    f'<input type="hidden" name="id" value="{e(r["id"])}">'
                    '<button class="secondary" type="submit">Remove rule</button></form>')
        n = per_rule.get(r["id"], 0)
        rule_rows.append([Raw(f'<b>{e(r["name"])}</b><br><span class="muted">alert when {e(B.describe(r))}</span>'),
                          B.TREATMENT_LABEL[r["treatment"]],
                          Raw(f'<a href="/business?rule={e(r["id"])}">{n:,} open</a>' if live else f"{n:,} open"),
                          Raw(acts)])
    per_page = MAX_SHOWN if rule else FIRST_SHOWN
    try:
        pg = max(1, int(q.get("page") or 1))
    except ValueError:
        pg = 1
    pages = max(1, -(-len(items) // per_page))
    pg = min(pg, pages)
    shown = items[(pg - 1) * per_page: pg * per_page]

    def page_link(n: int, label: str) -> str:
        return f'<a class="chip" href="/business?show={e(show)}' + (f"&rule={e(rule)}" if rule else "") + f'&page={n}">{e(label)}</a>'
    pager = ""
    if live and pages > 1:          # every alert can be reached, however many there are
        pager = ('<div class="chips pager">' + (page_link(pg - 1, "← newer") if pg > 1 else "")
                 + f'<span class="muted">page {pg} of {pages}</span>'
                 + (page_link(pg + 1, "older →") if pg < pages else "") + "</div>")
    chips = ""
    if live:
        tail = f"&rule={e(rule)}" if rule else ""
        chips = ('<div class="chips">' + "".join(
            f'<a class="chip" href="/business?show={k}{tail}"{" aria-current=page" if show == k else ""}>{e(label)}</a>'
            for k, label in (("open", f"open ({c.get('open', 0):,})"), ("closed", f"closed ({c.get('closed', 0):,})"),
                             ("all", "all")))
                 + (f' <span class="muted">only the rule “{e(rule)}” &middot; '
                    f'<a href="/business?show={e(show)}">every rule</a></span>' if rule else "") + "</div>")
    hist = table(["when", "who", "through", "what changed", "version"],
                 [[Raw(f'<span class="nowrap">{e(fmt_ts(h.get("at")))}</span>'), h.get("by", ""), h.get("via", ""),
                   h.get("change", ""), h.get("version", "")] for h in B.history(root)[:40]],
                 empty="No rule has been added yet.")
    ck = CK.load(root).now() if paths.root else None
    body = (heading("Business alerts",
                    "Things happening in the real world that the business wants to hear about: the data is correct, "
                    "the event is real. They are not data errors: nothing here is corrected, set aside or healed, "
                    "and only a person closes an alert.")
            + (f'<section class="card notice err">The rules file cannot be read: {e(err)}</section>' if err else "")
            + '<section class="card"><h2>The rules</h2>'
            + (f'<p class="sub">Dates “in the past” are judged against the workspace clock: {e(ck.date().isoformat())}.</p>'
               if ck else "")
            + table(["rule", "when it happens", "alerts", ""], rule_rows,
                    empty="No business rule yet. Add one below, or with `pa business add`.") + "</section>"
            + f'<section class="card business"><h2>Alerts <span class="more muted">{len(shown):,} of {len(items):,} shown, newest first</span></h2>{chips}'
            + ("".join(_alert(a, live) for a in shown)
               or '<p class="empty">No business alert here.</p>')
            + pager
            + (f'<p class="muted">{len(items) - len(shown):,} more: choose one rule in the '
               'table above to see its alerts.</p>' if len(items) > len(shown) and not pager else "") + "</section>"
            + (_rule_form(tables) if live else "")
            + f'<section class="card"><h2>Every change to the rules</h2>{hist}</section>')
    return page("Business alerts", "business", body, links, now)


def rule_from_form(f) -> dict:
    """The rule a person typed into the form (``f(name)`` gives a field's text)."""
    kind = f("kind")
    rule = {"id": f("id"), "name": f("name"), "kind": kind, "table": f("table"), "message": f("message"),
            "treatment": f("treatment") or "record"}
    if f("per"):
        rule["per"] = [x.strip() for x in f("per").split(",") if x.strip()]
    if f("date"):
        rule["date"] = f("date")
    when = [B.parse_condition(ln) for ln in f("when").splitlines() if ln.strip()]
    if when:
        rule["when"] = when

    def other():
        if f("other_column"):
            spec = {"column": f("other_column")}
            if f("other_table"):
                spec["table"] = f("other_table")
                spec["match"] = dict(tuple(x.strip() for x in pair.split("=", 1)) for pair in f("match").split(",")
                                     if "=" in pair)
            return spec
        return None
    if kind == "limit":
        rule["column"], rule["direction"] = f("column"), f("direction") or "above"
        if f("value"):
            try:
                rule["limit"] = {"value": float(f("value"))}
            except ValueError:
                raise B.RuleError(f"the fixed limit {f('value')!r} is not a number") from None
        else:
            rule["limit"] = other()
    elif kind == "later_than":
        rule["time"], rule["reference"], rule["allowance"] = f("column"), other(), f("allowance") or 0
    else:
        rule["column"], rule["relative_to"] = f("column"), f("relative_to") or "clock"
    return rule
