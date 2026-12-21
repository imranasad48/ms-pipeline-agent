"""Governance audit under Rules (engineer view, D20): four parts, each its own address.

* Contracts: every pipeline's contract, with a search; a contract opens to its sources, steps and checks.
* Provenance: who created each pipeline, when, through what; the full prompt when a row opens.
* Guarantees: what the system does by itself and what it never does, as cards, each naming the code
  that enforces it (guarantees.py), with the validation gate and the life cycle for engineers.
* Audit trail: decisions only (who, what, when), ten rows and "Load more", a link to each proposal,
  and the export.

The treatment-policy summary is not repeated here: it is the Policy tab."""
from __future__ import annotations

from html import escape as e
from urllib.parse import quote

from ... import guarantees as GU
from .. import governance as GV
from ..data import load_history, provenance
from . import governancepage as GP
from . import kit as K
from . import words as W
from . import model as M

BASE = "/rules?tab=audit"


def _q(query: dict, k: str, d: str = "") -> str:
    return ((query or {}).get(k) or [d])[0]


def contracts_part(w: M.World, query: dict) -> str:
    q = _q(query, "q").strip().lower()
    cs = [c for c in GV.load_contracts(w.paths.manifests)
          if not q or q in (c["pipeline_id"] + " " + str(c.get("brief") or "") + " "
                            + str((c.get("destination") or {}).get("table") or "")).lower()]
    one = _q(query, "open")
    rows = []
    for c in cs:
        dest = (c.get("destination") or {}).get("table") or "-"
        detail = f'<div class="tech">{GV._contract_html(c, True)}</div>'
        rows.append(K.openrow(c["pipeline_id"], f"version {c.get('version')} · writes {dest} · "
                              f"{W.count(len(c.get('checks') or []), 'check')} · {W.count(len(c.get('sources') or []), 'source')}",
                              K.btn("Pipeline", f"/pipeline/{quote(c['pipeline_id'])}", sm=True, ghost=True), detail,
                              attrs="open" if one == c["pipeline_id"] else ""))
    filt = (f'<form class="filters" method="get" action="/rules">{K.hidden({"tab": "audit", "s": "contracts"})}'
            + K.search("q", _q(query, "q"), "Find a contract") + "</form>")
    return (f'<div class="bd">{filt}</div><div style="border-top:1px solid var(--line)">'
            + K.rows(rows, "No contract matches." if q else "No contract yet.") + "</div>")


def provenance_part(w: M.World) -> str:
    prov = provenance(load_history(w.paths.history))
    rows = []
    for c in GV.load_contracts(w.paths.manifests):
        r = prov.get(c["pipeline_id"])
        if not r:
            rows.append(K.row(c["pipeline_id"], "not recorded: built before generation history was kept"))
            continue
        when = K.when(r.get("finished_at") or r.get("started_at"), w.now) or ""
        detail = (K.kv([("Created by", f'{r.get("actor", "?")} through {r.get("channel", "?")}'), ("When", when),
                        ("From sources", ", ".join(str(x) for x in r.get("sources") or [])),
                        ("Rows at creation", f'{r["rows_loaded"]:,}' if r.get("rows_loaded") is not None else ""),
                        ("Job", K.Raw(f'<a class="mono" href="/jobs/{e(r["job_id"])}">{e(r["job_id"])}</a>') if r.get("job_id") else "")])
                  + f'<div class="faint" style="font-size:12.5px">The prompt, in full</div><pre class="prompt">{e(str(r.get("prompt") or ""))}</pre>')
        rows.append(K.openrow(c["pipeline_id"], f'{r.get("actor", "?")} · {when}', "", detail))
    return K.rows(rows, "No pipeline yet.")


def guarantees_part(w: M.World) -> str:
    try:
        alone = GU.alone(w.ws)
    except Exception:                                                  # noqa: BLE001
        alone = []
    never = "".join(f'<div class="gcard"><div class="t">{e(t)}</div><p>{e(d)}</p>'
                    f'<details><summary class="faint">Where the code enforces it</summary><code>{e(where)}</code></details></div>'
                    for t, d, where in GU.NEVER)
    by_self = "".join(f'<div class="gcard ok"><p>{e(what)}</p><details><summary class="faint">For engineers</summary>'
                      f'<code>{e(where)}</code></details></div>' for what, where in alone)
    gate = ('<p>A fix is ready for approval only if the check it targets passes after the change, nothing that passed '
            'before fails, and no new failure appears; a check that still fails is excused only when it also fails in the '
            'control run. A check the change itself redefined is never counted as evidence: approving it needs a second '
            'confirmation that names each redefined check.</p>'
            '<p>One heal per incident group and occurrence. A rejected, failed or escalated occurrence is not healed again '
            'while its files are unchanged. An approved fix is verified before the incident is closed.</p>')
    return (f'<div class="bd vstack" style="gap:16px"><h3 class="lbl">It never does</h3><div class="gcards">{never}</div>'
            f'<h3 class="lbl">It does by itself</h3><div class="gcards">{by_self or K.empty("Nothing.")}</div>'
            f'<details class="sect"><summary class="row">{K.icon("chev", "chev")}<span>The validation gate and the life cycle'
            f'</span></summary><div class="bd muted vstack" style="gap:8px">{gate}</div></details></div>')


def trail_part(w: M.World, query: dict) -> str:
    rec = [x for x in GP.record(w) if x["decision"] != "Waiting"]           # decisions only
    off, lim = K.page_of(query)
    body = []
    for x in rec[off:off + lim]:
        what = K.Raw(f'<a href="{e(x["href"])}">{e(x["what"])}</a>') if x.get("href") else x["what"]
        body.append([K.when(x["at"], w.now) or "", what, x["decision"], x["who"] or "—"])
    from .engineer import _part_rows
    return _part_rows("audit-list", body, len(rec), off, "/rules", query, ["When", "What", "Decision", "Who"],
                      "No decision recorded yet.")


def render(w: M.World, query: dict) -> str:
    s = _q(query, "s", "contracts")
    s = s if s in ("contracts", "provenance", "guarantees", "trail") else "contracts"
    if s == "trail" and (_q(query, "part") == "audit-list" or K.page_of(query)[0]):
        return trail_part(w, query)
    n_dec = sum(1 for x in GP.record(w) if x["decision"] != "Waiting")
    seg = K.seg([("Contracts", BASE, s == "contracts"), ("Provenance", BASE + "&s=provenance", s == "provenance"),
                 ("Guarantees", BASE + "&s=guarantees", s == "guarantees"),
                 (f"Audit trail · {n_dec:,}" if n_dec else "Audit trail", BASE + "&s=trail", s == "trail")])
    export = (K.btn("Export", "/governance/record.csv", sm=True, ghost=True) if s == "trail" and n_dec else "")
    top = f'<div class="bd" style="padding-bottom:{"0" if s == "contracts" else "12px"}"><div class="bt">{seg}<span class="sp"></span>{export}</div></div>'
    part = {"contracts": lambda: contracts_part(w, query), "provenance": lambda: provenance_part(w),
            "guarantees": lambda: guarantees_part(w), "trail": lambda: trail_part(w, query)}[s]()
    sep = "" if s in ("contracts", "guarantees") else '<div style="border-top:1px solid var(--line)"></div>'
    return top + sep + part
