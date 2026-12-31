"""Business rules under Rules (engineer view, D18): three parts, each its own address.

* Rules: one line each (name, its condition small, how you are told, its open alerts as a link to
  them); "Add rule" at the top; "Close all its open alerts" and "Remove rule" in the row's menu, each
  asking first.
* Alerts: grouped by rule; a group opens to a compact table (date, what, how much, Close); ten rows
  and the rest a press away; sort by date or size; tick several and close them with one note. Alerts
  that were already in the data when the rule was added are said once per group, with a filter.
* Rule changes: who changed which rule, when.

The same code and forms as before (business.py, server.py /business/*): nothing here closes or
changes anything by itself, and only a person closes an alert."""
from __future__ import annotations

from html import escape as e
from urllib.parse import quote

from ... import business as B
from ... import clock as CK
from . import kit as K
from . import model as M
from . import words as W

BASE = "/rules?tab=business"
GROUP_ROWS = 10


def _q(query: dict, k: str, d: str = "") -> str:
    return ((query or {}).get(k) or [d])[0]


def _entity(a: dict) -> str:
    return ", ".join(f"{str(k).replace('_', ' ')} {v}" for k, v in (a.get("entity") or {}).items())


def _size(a: dict) -> str:
    rows = int(a.get("rows") or 0)
    worst = a.get("worst")
    if not isinstance(worst, (int, float)):
        how = ""
    elif a.get("kind") == "later_than":
        how = f" · up to {B.duration(worst)} late"                   # the rule measures seconds late
    else:
        how = f" · worst {worst:,.0f}" if abs(worst) >= 100 else f" · worst {worst:,.4g}"
    return f"{rows:,} row{'s' if rows != 1 else ''}" + how


def _load(w: M.World):
    try:
        return B.load(w.root), ""
    except B.RuleError as ex:
        return {"version": 0, "rules": []}, str(ex)


# ------------------------------------------------------------------ Rules
def _rule_menu(r: dict, n_open: int, back: str) -> str:
    close = (K.ask(f"Close all {n_open:,} open alerts", f"Closes every open alert of “{r['name']}”. Nothing in the data is "
                   "changed. Recorded with your name.", "/business/close", {"rule_id": r["id"]}, back, "Close them",
                   note="What was done about them (optional)") if n_open else "")
    remove = K.ask("Remove rule", f"Removes the rule “{r['name']}”. Its alerts stay on record. Recorded with your name.",
                   "/business/remove", {"id": r["id"]}, back, "Remove the rule")
    return (f'<details class="ask menu"><summary class="btn sm ghost" aria-label="More for {e(r["name"])}">'
            f'{K.icon("more")}</summary><div class="askbox"><div class="vstack" style="gap:8px">{close}{remove}</div></div></details>')


def offered_part(doc: dict, live: bool) -> str:
    """Rules that were ticked before their number was known, and raise many: a person says yes or no to the number."""
    rows = []
    for o in doc.get("offered") or []:
        r = o["rule"]
        end = (f'<div class="bt nowrap">{K.post_button("/business/take", "Switch it on", {"id": r["id"]}, BASE, sm=True)}'
               f'{K.post_button("/business/leave", "Leave it out", {"id": r["id"]}, BASE, sm=True)}</div>' if live else "")
        rows.append(K.row(r["name"], f"Not switched on yet. Alert when {B.describe(r)}: on the data loaded when it was proposed that is "
                          f"{o['alerts']:,} alerts ({o['rows']:,} rows).", end))
    for o in doc.get("waiting") or []:
        r = o["rule"]
        end = f'<div class="bt nowrap">{K.post_button("/business/leave", "Leave it out", {"id": r["id"]}, BASE, sm=True)}</div>' if live else ""
        rows.append(K.row(r["name"], f"Accepted, and waiting for its table, which is not built. Alert when {B.describe(r)}. It is switched on by "
                          "itself as soon as the table is there.", end))
    return f'<div data-offered>{K.rows(rows, "", "")}</div>' if rows else ""


def offered_row(root) -> str:
    """On Home's "Needs you" card, at low priority: alert rules that wait for a yes or no because they would raise many.
    Setup says that it asks; without this the question stood only on a page nobody had a reason to open."""
    try:
        wait = B.load(root).get("offered") or []
    except B.RuleError:
        return ""                                          # said on the rules page, which cannot be read then
    if not wait:
        return ""
    each = "; ".join(f"“{o['rule']['name']}” {o['alerts']:,}" for o in wait[:3]) + (f" and {len(wait) - 3} more" if len(wait) > 3 else "")
    return (f'<div class="need low" data-low="alert-rules"><span class="bar"></span><div class="grow"><div class="ttl" style="font-weight:600">'
            f'{W.count(len(wait), "alert rule")} {"waits" if len(wait) == 1 else "wait"} for your yes or no</div>'
            f'<div class="muted" style="font-size:13.5px">Not switched on yet, because of how many alerts they would raise on the data that is '
            f'loaded: {e(each)}.</div></div><div class="acts">{K.status("Low priority", "mut")}'
            f'<a class="btn sm ghost" href="{e(BASE)}">Decide</a></div></div>')


def rules_part(w: M.World, doc: dict, per_rule: dict, live: bool) -> str:
    rows = []
    for r in doc["rules"]:
        n = per_rule.get(r["id"], 0)
        count = K.chip(f"{n:,} open", "warn" if n else "", href=f"{BASE}&s=alerts&rule={quote(r['id'])}") if n else K.chip("none open")
        told = K.chip(B.TREATMENT_LABEL[r["treatment"]], "biz")
        end = f'<div class="bt nowrap">{told}{count}{_rule_menu(r, n, BASE) if live else ""}</div>'
        rows.append(K.row(r["name"], "Alert when " + B.describe(r), end))
    return K.rows(rows, "No business rule yet.", "Add one with “Add rule”, or with `pa business add`.")


def _field(label: str, inner: str, wide: bool = False) -> str:
    return f'<label class="f{" wide" if wide else ""}"><span>{e(label)}</span>{inner}</label>'


def _inp(name: str, ph: str = "", required: bool = False) -> str:
    return f'<input class="in" type="text" name="{e(name)}" placeholder="{e(ph)}"{" required" if required else ""}>'


def add_form(w: M.World) -> str:
    """The form of the technical page (server.py /business/rule reads the same fields), drawn with the
    design system's parts."""
    tables = B.schema(w.paths.warehouse)
    def sel(name, opts):
        return f'<select class="in" name="{e(name)}">' + "".join(f'<option value="{e(v)}">{e(t)}</option>' for v, t in opts) + "</select>"
    fields = (_field("Id (short, no spaces)", _inp("id", "value_over_limit", True))
              + _field("Name", _inp("name", "A value higher than allowed", True))
              + _field("What kind of rule", sel("kind", [(k, B.KIND_LABEL[k]) for k in B.KINDS]))
              + _field("Table", sel("table", [(t, t) for t in sorted(tables)]))
              + _field("The column watched (value, time or date)", _inp("column", "", True))
              + _field("A value: above or below the limit", sel("direction", [("above", "above"), ("below", "below")]))
              + _field("Compared with a fixed number", _inp("value", "8"))
              + _field("Or with a column", _inp("other_column", "limit_column"))
              + _field("Of another table (optional)", _inp("other_table"))
              + _field("Matched on (this=that, …)", _inp("match", "key=key"))
              + _field("A time: allowance", _inp("allowance", "0, 30m, 6h, 2d"))
              + _field("A date in the past: compared with", _inp("relative_to", "clock (today) or a date column"))
              + _field("Only while (one per line: status=open, qty>0, type in a|b, note empty)",
                       '<textarea class="ta" name="when" rows="2"></textarea>', True)
              + _field("One alert per (columns)", _inp("per", "key"))
              + _field("The day it happened (column)", _inp("date"))
              + _field("Message ({rows}, {worst}, {limit}, {day} and the columns above are filled in)",
                       '<textarea class="ta" name="message" rows="2" required></textarea>', True)
              + _field("When it happens", sel("treatment", [(t, B.TREATMENT_LABEL[t]) for t in B.TREATMENTS])))
    cols = "".join(f"<li><b>{e(t)}</b>: {e(', '.join(c))}</li>" for t, c in sorted(tables.items()))
    return (f'<form method="post" action="/business/rule" class="vstack" style="gap:12px">{K.hidden({"back": BASE})}'
            '<p class="muted">The rule is checked against the loaded data before it is saved, and you are told how much it '
            'matches right now. Use the id of an existing rule to change it.</p>'
            f'<div class="fgrid">{fields}</div><div class="bt"><button class="btn primary" type="submit">Check against the '
            'data and save</button></div>'
            f'<details class="sect"><summary class="row faint" style="font-size:13px">The loaded tables and their columns'
            f'</summary><ul class="muted" style="padding:8px 18px 8px 34px">{cols}</ul></details></form>')


# ------------------------------------------------------------------ Alerts
HEADS = ["", "Date", "What", "How much", ""]


def _alert_table(items: list, live: bool, form_id: str) -> str:
    return K.table(HEADS, _alert_cells(items, live, form_id), "No alert here.")


def _alert_cells(items: list, live: bool, form_id: str) -> list:
    body = []
    for a in items:
        tick = (f'<input type="checkbox" name="alert_id" value="{e(a["alert_id"])}" form="{e(form_id)}" '
                f'aria-label="Choose this alert">' if live and a["status"] == "open" else "")
        what = e(_entity(a) or a.get("message") or "")
        state = ("" if a["status"] == "open" else
                 f'<div class="faint" style="font-size:12px">closed by {e(str(a.get("closed_by") or ""))}'
                 + (f': “{e(str(a["note"]))}”' if a.get("note") else "") + "</div>")
        close = (K.post_button("/business/close", "Close", {"alert_id": a["alert_id"]}, BASE + "&s=alerts", sm=True)
                 if live and a["status"] == "open" else "")
        body.append([K.Raw(tick), (a.get("day") or "", "num nw"),
                     K.Raw(f'<div>{what}</div><div class="faint" style="font-size:12.5px">{e(a.get("message") or "")}</div>{state}'),
                     (_size(a), "nw"), K.Raw(close)])
    return body


def alerts_part(w: M.World, doc: dict, query: dict, live: bool) -> str:
    status = _q(query, "status", "open")
    status = status if status in ("open", "closed", "all") else "open"
    rule = _q(query, "rule")
    sort = _q(query, "sort", "date")
    existing = _q(query, "existing")
    items = B.alerts(w.paths.incidents, status="" if status == "all" else status, rule_id=rule, limit=10 ** 7)
    if existing == "hide":
        items = [a for a in items if not a.get("existing")]
    elif existing == "only":
        items = [a for a in items if a.get("existing")]
    if sort == "size":
        items.sort(key=lambda a: (-(int(a.get("rows") or 0)), -(float(a["worst"]) if isinstance(a.get("worst"), (int, float)) else 0)))
    names = {r["id"]: r["name"] for r in doc["rules"]}
    groups: dict = {}
    for a in items:
        groups.setdefault(a["rule_id"], []).append(a)
    out, beyond = [], B.beyond(w.paths.incidents)
    for i, (rid, xs) in enumerate(groups.items()):
        more_ = beyond.get(rid, 0) if status != "closed" and existing == "" else 0
        n_exist = sum(1 for a in xs if a.get("existing"))
        form_id = f"close-{rid}"
        if rule:
            off, lim = K.page_of(query)
            shown = xs[off:off + lim]
        else:
            shown = xs[:GROUP_ROWS]
        rest = len(xs) - len(shown)
        note = (f'<div class="listline">{n_exist:,} of these were already in the data when the rule was added. '
                f'<a href="{e(K.url("/rules", query, existing="hide", offset=None))}">Hide them</a></div>' if n_exist and existing != "hide" else "")
        n_open = sum(1 for a in xs if a["status"] == "open")
        several = (f'<form id="{e(form_id)}" method="post" action="/business/close" class="listline bt">{K.hidden({"back": BASE + "&s=alerts"})}'
                   '<span>Tick several, then close them with one note:</span>'
                   '<input class="in" type="text" name="note" placeholder="What was done about them (optional)" style="max-width:340px">'
                   '<button class="btn sm" type="submit">Close the ticked alerts</button></form>' if live and n_open else "")
        if rule:                                  # one rule: every alert, ten at a time (Load more / Load all)
            from .engineer import _part_rows
            lst = _part_rows("biz-alerts", _alert_cells(shown, live, form_id), len(xs), K.page_of(query)[0], "/rules", query,
                             HEADS, "No alert here.")
            if K.page_of(query)[0] or _q(query, "part") == "biz-alerts":
                return lst
            body = note + several + lst
        else:
            more = (f'<div class="loadmore"><a class="btn ghost sm" href="{e(K.url("/rules", query, rule=rid, offset=None))}">'
                    f'Show {B.of_all(len(xs), more_) if more_ else f"all {len(xs):,}"}</a></div>' if rest else "")
            body = note + several + _alert_table(shown, live, form_id) + more
        out.append(K.openrow(names.get(rid, xs[0].get("rule_name") or rid),
                             (f"showing {B.of_all(len(xs), more_)} alerts" if more_ else
                              f"{len(xs):,} alert{'s' if len(xs) != 1 else ''}")
                             + (f" · {n_open + more_:,} open" if status != "open" and n_open else ""),
                             K.chip(f"{len(xs) + more_:,}", "warn" if n_open else ""), body,
                             cls="bgroup", attrs="open" if (rule or i == 0) else ""))
    seg = K.seg([(lab, K.url("/rules", query, status=k, offset=None), status == k)
                 for k, lab in (("open", "Open"), ("closed", "Closed"), ("all", "All"))])
    filt = (f'<form class="filters" method="get" action="/rules">{K.hidden({"tab": "business", "s": "alerts", "status": status, "rule": rule or None})}'
            + K.select("sort", "Sort", [("date", "Newest first"), ("size", "Largest first")], sort)
            + K.select("existing", "Already in the data", [("", "Shown"), ("hide", "Hidden"), ("only", "Only those")], existing)
            + '<noscript><button class="btn sm" type="submit">Apply</button></noscript></form>').replace(
        '<form class="filters"', '<form class="filters" data-autosubmit', 1)
    head = (f'<div class="bd vstack" style="gap:10px"><div class="bt">{seg}'
            + (f'<span class="faint">only “{e(names.get(rule, rule))}” · <a href="{e(K.url("/rules", query, rule=None, offset=None))}">every rule</a></span>' if rule else "")
            + f"</div>{filt}</div>")
    return head + (f'<div class="rows" style="border-top:1px solid var(--line)">{"".join(out)}</div>' if out
                   else K.empty("No business alert here.", "Change the filter to see others."))


# ------------------------------------------------------------------ Rule changes
def changes_part(w: M.World) -> str:
    return K.table(["When", "Who", "Through", "What changed", "Version"],
                   [[K.when(h.get("at"), w.now) or "", h.get("by", ""), h.get("via", ""), h.get("change", ""),
                     str(h.get("version", ""))] for h in B.history(w.root)[:200]],
                   "No rule has been added yet.")


def render(w: M.World, query: dict, live: bool = True) -> str:
    doc, err = _load(w)
    per_rule: dict = {}
    for a in B.alerts(w.paths.incidents, status="open", limit=10 ** 7):
        per_rule[a["rule_id"]] = per_rule.get(a["rule_id"], 0) + 1
    for rid, n in B.beyond(w.paths.incidents).items():       # counted, not listed one by one
        per_rule[rid] = per_rule.get(rid, 0) + n
    s = _q(query, "s", "rules")
    s = s if s in ("rules", "alerts", "changes") else "rules"
    n_open = sum(per_rule.values())
    seg = K.seg([("Rules", BASE, s == "rules"), (f"Alerts · {n_open:,} open" if n_open else "Alerts", BASE + "&s=alerts", s == "alerts"),
                 ("Rule changes", BASE + "&s=changes", s == "changes")])
    try:
        ck = CK.load(w.root).now().date().isoformat()
    except Exception:                                                  # noqa: BLE001
        ck = ""
    err_html = K.note(f"The rules file cannot be read: {err}", "bad") if err else ""
    if s == "rules":
        add = (f'<details class="ask"><summary class="btn primary sm">{K.icon("plus")}Add rule</summary>'
               f'<div class="askbox wide">{add_form(w)}</div></details>' if live else "")
        inner = (f'<div class="bd vstack" style="gap:10px"><div class="bt">{seg}<span class="sp"></span>{add}</div>'
                 + (f'<p class="faint" style="font-size:12.5px">Things happening in the real world that the business wants '
                    f'to hear about: the data is correct, the event is real. Dates “in the past” are judged against the '
                    f'workspace clock{": " + ck if ck else ""}.</p>') + "</div>"
                 + f'<div style="border-top:1px solid var(--line)">{offered_part(doc, live)}{rules_part(w, doc, per_rule, live)}</div>')
    elif s == "alerts":
        inner = f'<div class="bd" style="padding-bottom:0"><div class="bt">{seg}</div></div>' + alerts_part(w, doc, query, live)
    else:
        inner = (f'<div class="bd"><div class="bt">{seg}</div></div>'
                 f'<div style="border-top:1px solid var(--line)">{changes_part(w)}</div>')
    return err_html + inner
