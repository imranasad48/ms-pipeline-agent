"""Governance: the rules the system follows (the treatment policy, in plain words, changeable
here through the policy's own code), the record of who decided what, what the system can never
do (each statement names the code that enforces it), who approves, and the versions."""
from __future__ import annotations

import csv
import io
from html import escape as e

from ... import plain as P
from ... import treatment as T
from . import frame as U  # noqa: F401
from . import kit as K
from .. import health_data as HD
from . import model as M
from . import words as W

RECORD_SHOWN = 40

from ...guarantees import NEVER  # noqa: E402  (what the system can never do: stated once, from the code)


def _label(t: str) -> str:
    s = T.LABEL[t]
    return s[:1].upper() + s[1:]


def rules(w: M.World) -> dict:
    """The treatment policy for the page: {"policy", "rows", "error"}."""
    from ..policy import informational, policy_summary
    s = policy_summary(w.root)
    # which kinds are for information only comes from the learned limits (18-odd YAML files): kept while
    # none of the files it reads has changed (brief X1, speed: the Rules page asks for it four times)
    info = HD.cached(("informational", M.folders_key(w.paths.learned, w.paths.thresholds)),
                     lambda: informational(w.paths), ttl=300.0)
    return {"policy": s["policy"], "rows": s["policy"].table(info), "error": s.get("error"),
            "history": s.get("history") or []}


def record(w: M.World) -> list:
    """The decision record, newest first: [{at, what, decision, who}]."""
    out = []
    for r in w.d.get("audit") or []:
        table = w.table_name(w.pipeline_table(r.get("pipeline_id") or ""))
        status = r.get("status")
        decision = {"APPLIED": "Approved", "REJECTED": "Rejected", "READY_FOR_APPROVAL": "Waiting", "TRIED_NOT_PROVEN": "Waiting (with an objection)"}.get(status)
        if decision is None:
            continue                                  # not something a person decided or is asked to decide
        waiting = decision == "Waiting"
        reason = str(r.get("reason") or "").strip() if decision == "Rejected" else ""
        via = str(r.get("decided_via") or "").strip()
        out.append({"at": r.get("created_at") if waiting else r.get("decided_at"),
                    "what": f"Proposed change to {table}, after this was seen: {P.name(r.get('check_id') or '').lower()}"
                            + (f". Why: {W.scrub(reason)[:200]}" if reason else ""),
                    "decision": decision,
                    "who": "" if waiting else str(r.get("decided_by") or "") + (f" ({via})" if via else ""),
                    "href": f"/review/{r['proposal_id']}" if r.get("proposal_id") else ""})
    for h in T.history(w.root):
        out.append({"at": h.get("at"), "what": "Rule changed: " + W.scrub(str(h.get("change") or "")),
                    "decision": "Changed", "who": str(h.get("by") or "")})
    from ... import normal as N
    for h in N.history(w.root):
        out.append({"at": h.get("at"), "decision": "Accepted" if h.get("op") == "accept" else "Taken back",
                    "what": f'Counts as normal{"" if h.get("op") == "accept" else " no longer"}: {P.name(h["check_id"]).lower()}, '
                            f'{w.source_name(h["source"])}, {h["period"]}' + (f'. {W.scrub(str(h.get("how") or ""))[:200]}' if h.get("how") else ""),
                    "who": str(h.get("by") or ""), "href": f'/evidence/{h["incident"]}' if h.get("incident") else ""})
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
    try:
        from ...assistant import record as AR
        for h in AR.decisions(w.root):
            out.append({"at": h["at"], "what": W.scrub(h["what"])[:300], "decision": "Confirmed",
                        "who": f"through the assistant, by {h['who'] or 'unknown'}"})
    except Exception:                                                  # noqa: BLE001
        pass
    try:                                                               # brief X3: dashboards
        from ...dashboards import definition as DD
        said = {"accepted": ("Accepted", "Dashboard accepted: it is shown in Grafana"),
                "changed": ("Changed", "Dashboard changed in Grafana"),
                "removed": ("Removed", "Dashboard removed from Grafana"),
                "discarded": ("Discarded", "Dashboard draft discarded")}
        for h in DD.read_record(w.root, 1000):
            if h.get("kind") in said:
                word, what = said[h["kind"]]
                out.append({"at": h.get("at"), "what": f"{what}: {W.scrub(str(h.get('title') or ''))[:200]}",
                            "decision": word, "who": str(h.get("by") or ""),
                            "href": f"/dashboards/{h['dashboard']}" if h["kind"] in ("accepted", "changed") else ""})
    except Exception:                                                  # noqa: BLE001
        pass
    try:                                                               # brief X6: load anyway, a pipeline asked for
        from ... import decided as D
        for h in D.read(w.root):
            out.append({"at": h.get("at"), "what": W.scrub(str(h.get("what") or ""))[:400], "decision": h.get("decision") or "Decided",
                        "who": f"{h.get('by') or ''} ({h.get('via')})",
                        "href": f"/evidence/{h['incident_id']}" if h.get("incident_id") else ""})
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


GROUPS = (("Files arriving", ("freshness.", "stale.")), ("Columns and structure", ("schema.",)),
          ("Rows and records", ("volume.", "nulls.", "duplicates.", "ordering.")),
          ("Values", ("value_range.", "referential.", "hygiene.")), ("Readings", ("series.", "mix.")), ("Warehouse", ("warehouse.",)))
GROUP_SHOWN = 4
TABS = (("rules", "Rules"), ("business", "Business rules"), ("record", "Decision record"), ("guarantees", "Guarantees"))


def group_of(kind: str) -> str:
    return next((g for g, pre in GROUPS if any(kind.startswith(x) for x in pre)), "Other")


def _summary(rs: list) -> str:
    n = {}
    for r in rs:
        n[r["treatment"]] = n.get(r["treatment"], 0) + 1
    verb = {"block": "block the load", "propose": "work out a fix", "ask": "ask you", "record": "record only",
            "notify": "tell you", "quarantine": "set rows aside", "rebuild": "rebuild the table"}
    one = {"block": "blocks the load", "propose": "works out a fix", "ask": "asks you", "record": "records only",
           "notify": "tells you", "quarantine": "sets rows aside", "rebuild": "rebuilds the table"}
    head = W.count(len(rs), "rule")
    if len(n) == 1:
        t = next(iter(n))
        return f"{head} · all " + {"ask": "ask you first"}.get(t, verb[t])
    return head + "".join(f" · {c} {one[t] if c == 1 else verb[t]}" for t, c in sorted(n.items(), key=lambda x: -x[1]))


def _rule_row(r: dict, back: str) -> str:
    """One rule: its choice is held until "Save changes" (D19: the bar says what is unsaved); a rule
    changed from the default says so, with a reset."""
    opts = "".join(f'<option value="{e(t)}"{" selected" if t == r["treatment"] else ""}>{e(_label(t))}</option>'
                   for t in r["choices"])
    pick = (f'<label class="sel"><select name="t:{e(r["kind"])}" form="policyform" data-was="{e(r["treatment"])}" '
            f'aria-label="What the system does: {e(r["name"])}">{opts}</select></label>')
    reset = (f'<button class="chip acc btnlike" type="submit" form="policyform" name="reset" value="{e(r["kind"])}" '
             f'data-reset data-default="{e(r["default"])}" title="Back to the default: {e(_label(r["default"]))}">'
             "changed from default · reset</button>" if r["set"] else "")
    return K.row(r["name"], r["seen"], f'<div class="bt nowrap">{reset}{pick}</div>', cls="sub-row")


def savebar(back: str) -> str:
    """The one place a policy change is saved or thrown away (D19)."""
    return (f'<form id="policyform" method="post" action="/policy/save">{K.hidden({"back": back})}</form>'
            '<div class="savebar" id="savebar" hidden><span class="n">0 unsaved changes</span>'
            '<span class="what faint" style="font-weight:400;color:inherit;opacity:.7"></span><span class="sp"></span>'
            '<button class="btn ghost sm" type="button" data-discard>Discard</button>'
            '<button class="btn primary sm" type="submit" form="policyform">Save changes</button></div>'
            '<noscript><button class="btn primary sm" type="submit" form="policyform">Save changes</button></noscript>')


def normal_part(w: M.World, back: str) -> str:
    """What was said to be normal (normal.py), newest first, each with the way to take it back."""
    from ... import normal as N
    rows = []
    for k, r in reversed(list(N.active(w.root).items())):
        col = r["check_id"].partition(":")[2]
        rows.append([f'{P.name(r["check_id"])}' + (f", column {col}" if col else "") + f', in {w.source_name(r["source"])}',
                     r["period"], N.says(r), f'{r.get("by") or "unknown"} · {W.scrub(str(r.get("how") or ""))[:160]}',
                     K.when(r.get("at"), w.now) or "", K.Raw(K.post_button("/policy/normal-undo", "Take it back", {"key": k}, back, sm=True))])
    n = len(rows)
    asks = [[f'{P.name(r["check_id"])}' + (f", column {c}" if (c := r["check_id"].partition(":")[2]) else "") + f', in {w.source_name(r["source"])}',
             r["period"], N.says(r),
             K.Raw(K.ask("Fine from now on", N.says(r) + " Later deliveries with the same are quiet; what goes beyond it is still found.",
                         "/incident-action", {"incident_id": r["incident"], "action": "fine"}, back, "Yes, this is fine", note="Why (optional)"))]
            for r in reversed(N.explained(w.root)) if r.get("incident")]
    waiting = (K.section("Explained, and not yet said to be fine",
                         '<div class="bd vstack"><p class="muted">The system looked at these and had nothing to change. Each is told again '
                         "with every delivery like it until you say that it is fine.</p>"
                         + K.table(["What was seen", "Delivery", "What your word would cover", ""], asks) + "</div>", hid="explained") if asks else "")
    return waiting + K.section("What counts as normal by now",
                     '<div class="bd vstack"><p class="muted">Limits follow the deliveries that were accepted. When a finding is '
                     "closed because nothing was wrong, or a change for it was approved, the same thing in a later delivery is "
                     "not a finding any more; more than that still is. Take one back and it is checked as before.</p>"
                     + (f'<details{" open" if n <= 20 else ""}><summary class="faint">{n:,} in the list</summary>' if n else "")
                     + K.table(["What was seen", "Delivery", "What it covers", "Accepted by", "When", ""], rows, "Nothing was accepted so far.")
                     + ("</details>" if n else "") + "</div>", hid="normal")


def worth_part(w: M.World, back: str) -> str:
    """The kinds of what is worth knowing (worth.py), each with its switch and how many were recorded."""
    from ... import worth as WO
    no, n = WO.off(w.root), WO.counts(w.paths.incidents)
    rows = [[name, K.Raw(K.status("Not told", "mut") if k in no else K.status("Told", "ok")),
             f"{n.get(k, 0):,}" + (" (recorded, not told)" if k in no and n.get(k) else ""),
             K.Raw(K.post_button("/policy/worth", "Tell me again" if k in no else "Do not tell me",
                                 {"kind": k, "told": "1" if k in no else "0"}, back, sm=True))] for k, name in WO.KINDS.items()]
    return K.section("Worth knowing",
                     '<div class="bd vstack"><p class="muted">Unusual and still valid: a delivery with far fewer or more rows '
                     "than this source usually has, a value larger or smaller than every one before it, or a column that may be missing "
                     "and stopped coming. It is one line in "
                     "Activity and in the daily summary. It never holds a load, asks for a decision or counts as a fault.</p>"
                     + K.table(["What", "Now", "Recorded so far", ""], rows, "") + "</div>", hid="worth")


def rules_tab(w: M.World, query: dict, eng: bool, on_rules: bool = False) -> str:
    back = "/governance"
    g = rules(w)
    pol = g["policy"]
    q = (query.get("q") or [""])[0].strip().lower()
    changed = (query.get("changed") or [""])[0] == "1"
    rs = [r for r in g["rows"] if (not q or q in (r["name"] + " " + r["seen"]).lower()) and (not changed or r["set"])]
    n_changed = sum(1 for r in g["rows"] if r["set"])
    out = []
    first = True
    for gname, _ in GROUPS + (("Other", ()),):
        members = [r for r in rs if group_of(r["kind"]) == gname]
        if not members:
            continue
        shown = "".join(_rule_row(r, back) for r in members[:GROUP_SHOWN])
        rest = members[GROUP_SHOWN:]
        extra = (f'<details class="sect"><summary class="row faint" style="font-size:13px">Show {len(rest)} more in this group'
                 f'</summary>{"".join(_rule_row(r, back) for r in rest)}</details>' if rest else "")
        out.append(f'<details class="sect grp"{" open" if first or q or changed else ""}><summary class="row">'
                   f'<div class="grow"><span class="ttl">{e(gname)}</span> <span class="faint" style="font-size:13px;'
                   f'margin-left:8px">{e(_summary(members))}</span></div>{K.icon("chev", "chev")}</summary>'
                   f'<div class="rows" style="background:var(--surface-2)">{shown}{extra}</div></details>')
        first = False
    lst = f'<div id="rules-list">{"".join(out) or K.empty("No rule matches.", "Try other words, or clear the filter.")}</div>'
    if (query.get("part") or [""])[0] == "rules-list":
        return lst
    means = "".join(f'<p><b>{e(_label(t))}.</b> {e(T.means(t, w.ws).replace("“Handled automatically”", "“Handled for you”"))}</p>'
                    for t in T.TREATMENTS)
    chip = K.chip(f"Changed from default · {n_changed}", "acc" if changed else "",
                  href=K.url("/governance", query, changed=None if changed else "1"))
    filt = K.filters("/governance", "rules-list", K.hidden({"tab": "rules"}) + K.search("q", q, "Find a rule")
                     + (K.hidden({"changed": "1"}) if changed else "")) .replace("</form>", chip + "</form>", 1)
    exceptions = ""
    if pol.overrides:
        ex = []
        for o in pol.overrides:
            where = " and ".join(x for x in (w.source_name(o["source"]) if o.get("source") else "",
                                             f'the column {o["column"]}' if o.get("column") else "") if x)
            ex.append([f'{P.KINDS[o["kind"]][0]}, in {where}', _label(o["treatment"]),
                       K.Raw(K.post_button("/policy/unset", "Remove", {"kind": o["kind"], "source": o.get("source", ""),
                                                                      "column": o.get("column", "")}, back, sm=True))])
        exceptions = K.table(["When this happens", "The system will", ""], ex)
    rows_form = (f'<form method="post" action="/policy/rows" class="acts" style="align-items:center">{K.hidden({"back": back})}'
                 '<label>Tell me when one load sets aside this many rows or more by one rule</label>'
                 f'<input class="in" type="text" name="rows" inputmode="numeric" value="{pol.quarantine_notify_rows}" '
                 'style="width:90px" aria-label="Rows"><button class="btn sm" type="submit">Save</button></form>'
                 '<p class="faint" style="font-size:12.5px;margin-top:6px">You are also told the first time a rule sets rows aside.</p>')
    err = (K.note(f"The rules file cannot be read, so the defaults apply until it is fixed: {W.scrub(g['error'])}", "warn")
           if g["error"] else "")
    return (savebar("/rules" if on_rules else "/governance?tab=rules") + f'<div class="bd vstack" style="gap:12px">{err}<details class="sect" style="background:var(--surface-2);'
            f'border-radius:10px"><summary class="row">{K.icon("chev", "chev")}<span>What each choice means</span></summary>'
            f'<div class="bd prose">{means}<p class="faint">A load that fails, or a table that is missing, is not in this '
            'list: you are always told about those at once.</p></div></details>'
            f'{filt}</div>{lst}'
            + normal_part(w, back) + worth_part(w, back)
            + K.section("Exceptions and rows set aside", f'<div class="bd vstack">{exceptions}{rows_form}</div>', hid="set-aside")
            + (f'<div class="bd faint" style="font-size:12.5px">The policy file and every version: <a href="/rules?tab=policy">'
               "Rules, for engineers</a>.</div>" if eng and not on_rules else ""))


def business_tab(w: M.World, query: dict, eng: bool) -> str:
    from ... import business as B
    try:
        doc = B.load(w.root)
        err = ""
    except Exception as ex:                                            # noqa: BLE001
        doc, err = {"rules": []}, str(ex)
    groups = {g["name"]: g for g in w.business_groups()}
    items = []
    for r in doc["rules"]:
        name = r.get("name") or r.get("id")
        g = groups.get(name)
        end = K.chip(f'{g["open"]:,} open', "biz", dot=True) if g else K.chip("Nothing open", "ok", dot=True)
        items.append(K.row(name, "You are told when " + B.describe(r, w.names) + ".", end, href="/business"))
    lead = ('<div class="bd"><p class="muted">Things that happen in the business, such as an order delivered late. The '
            "system tells you; it never changes the data because of them.</p>"
            '<div class="acts" style="margin-top:10px"><a class="btn" href="/business">Add or change a business rule</a>'
            '<a class="btn ghost" href="/activity?show=business">See the alerts</a></div></div>')
    return lead + (K.note(err, "warn") if err else "") + K.rows(items, "No business rule is set up yet.")


def record_tab(w: M.World, query: dict, eng: bool) -> str:
    rec = record(w)
    kind = (query.get("decision") or [""])[0]
    listed = [x for x in rec if not kind or x["decision"] == kind]
    off, lim = K.page_of(query)
    tone = {"Approved": "ok", "Rejected": "warn", "Waiting": "warn", "Changed": "acc", "Confirmed": "acc", "Answered": ""}
    rows = [[K.when(x["at"], w.now), x["what"], K.Raw(K.status(x["decision"], tone.get(x["decision"], "mut"))), x["who"] or "—"]
            for x in listed[off:off + lim]]
    tbl = K.table(["When", "What", "Decision", "Who"], rows, "No decision has been made yet.")
    nxt = K.more(K.url("/governance", query, offset=off + len(rows), part="record-list"), "record-list", off + len(rows), len(listed))
    if off:
        import re as _re
        m = _re.search(r"<tbody>(.*)</tbody>", tbl, flags=_re.S)
        return f'<table><tbody>{m.group(1) if m else ""}</tbody></table>' + nxt
    lst = f'<div id="record-list" data-list>{tbl}{nxt}</div>'
    if (query.get("part") or [""])[0] == "record-list":
        return lst
    kinds = sorted({x["decision"] for x in rec})
    filt = K.filters("/governance", "record-list", K.hidden({"tab": "record"})
                     + K.select("decision", "Decision", [("", "All")] + [(k, k) for k in kinds], kind))
    return f'<div class="bd">{filt}</div>{lst}'


def guarantees_tab(w: M.World, query: dict, eng: bool) -> str:
    # the engineer view: where the code enforces each one, shown when its row is opened (detail on open)
    never = "".join(K.openrow(a, b, "", f'<p class="faint" style="font-size:13px">Enforced in: {e(c)}.</p>',
                              lead=K.icon("governance", "ok-ic")) if eng else K.row(a, b, lead=K.icon("governance", "ok-ic"))
                    for a, b, c in NEVER)
    g = rules(w)
    owner = (w.ws.cfg.get("user") if w.ws is not None else None) or "The person at this computer"
    who = K.card("Who can approve", '<div class="bd">' + K.kv([(str(owner), "Owner")])
                 + '<p class="faint" style="font-size:12.5px;margin-top:8px">There is no sign-in yet: whoever opens these pages '
                   "on this computer decides under this name. Adding people is not available yet.</p></div>")
    versions = K.table(["Table", "Definition version"], [[t["name"], str(t.get("version") or 1)] for t in w.tables])
    ver = K.card("Versions", '<div class="bd">' + K.kv([("Your rules", f"version {g['policy'].version}")])
                 + '<p class="faint" style="font-size:12.5px;margin:8px 0">Every approved change raises the version and stays '
                   "in the record. A change is undone by a new proposal, not from this page.</p></div>" + versions)
    return (f'<div class="bd"><p class="muted">What the system can never do. Each is enforced by the code, not by a setting.</p></div>'
            f'<div class="rows">{never}</div><div class="bd"><div class="g2">{who}{ver}</div></div>')


def render(w: M.World, eng: bool, flash: str = "", flash_error: bool = False, runtime: dict | None = None,
           query: dict | None = None) -> str:
    query = query or {}
    tab = (query.get("tab") or ["rules"])[0]
    tab = tab if tab in dict(TABS) else "rules"
    fn = {"rules": rules_tab, "business": business_tab, "record": record_tab, "guarantees": guarantees_tab}[tab]
    part = (query.get("part") or [""])[0]
    if part in ("rules-list", "record-list"):
        return fn(w, query, eng)
    from ... import business as B
    try:
        n_biz = len(B.load(w.root)["rules"])
    except Exception:                                                  # noqa: BLE001
        n_biz = 0
    counts = {"rules": len(rules(w)["rows"]), "business": n_biz, "record": len(record(w))}
    tabs = K.tabs([(label, f"/governance{'' if k == 'rules' else '?tab=' + k}", k == tab, counts.get(k), "")
                   for k, label in TABS])
    main = f'<section class="card">{tabs}{fn(w, query, eng)}</section>'
    cards = "".join(f'<section class="card"><div class="bd" style="display:flex;gap:12px">{K.icon("governance", "ok-ic")}'
                    f'<div><div class="ttl" style="font-weight:600">Never {e(a[:1].lower() + a[1:])}</div><div class="muted" style="font-size:13.5px">'
                    f'{e(b)}</div></div></div></section>' for a, b, _ in NEVER[:3])
    foot = f'<div class="g3" style="display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:16px">{cards}</div>'
    act = K.btn("Export the record", "/governance/record.csv") if record(w) else ""
    body = (K.head("Governance", "The rules the system follows, and a record of who decided what.", act)
            + main + (foot if tab != "guarantees" else ""))
    here = "/governance" + ("" if tab == "rules" else f"?tab={tab}")
    return K.shell("Governance", "governance", body, eng, K.Ctx.of(w, here, runtime), flash=flash, flash_error=flash_error)
