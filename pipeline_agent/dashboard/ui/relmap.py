"""How tables relate (brief X2, the Data page map): one map with two kinds of line.

* "built from": a source to each table built from it (the pipelines' own record);
* "points to": a table to a reference table. A line is drawn only where a check stands behind it:
  a reference check in a contract (child source → parent source) or a dbt `relationships` test.
  The check's source is carried to the table built from it: the child side to the contract's own
  table, when that table is built from the child source; the parent side to the table built from the
  parent source alone (the table that stands for it). No table, or the same table: no line.

A picker above the map: a table shows its sources, the tables it points to and the tables that point
to it; a source shows the tables built from it; "Show everything" clears. Pressing a box picks it. The
choice is kept in the page address (``pick=t:<table>`` / ``pick=s:<source>``).

The map is one SVG drawn to the card's width (no sideways scroll at any width; it grows downwards).
Below 700 px the map is not drawn: the picked item's links are a list instead."""
from __future__ import annotations

import re
from html import escape as e
from pathlib import Path
from urllib.parse import quote

import yaml

from . import kit as K
from . import words as W
from . import model as M

W_ = 1000                     # the drawing's own width; it is scaled to the card
BOX_W, BOX_H, STEP = 290, 26, 34
SRC_X, TAB_X = 8, 470         # the two columns: sources, tables; "points to" curves out right of the tables
TOP = 30
NAME_MAX = 40


# ------------------------------------------------------------------ what is there
def _dbt_relationships(root: Path) -> list:
    """[(model, column, to model, to column)] from the dbt project's own tests (models/**/*.yml)."""
    out = []
    models = Path(root) / "dbt" / "models"
    if not models.is_dir():
        return out
    for f in sorted(list(models.rglob("*.yml")) + list(models.rglob("*.yaml"))):
        try:
            doc = yaml.safe_load(f.read_text()) or {}
        except Exception:                                              # noqa: BLE001
            continue
        for m in doc.get("models") or []:
            for col in (m or {}).get("columns") or []:
                for t in list((col or {}).get("tests") or []) + list((col or {}).get("data_tests") or []):
                    rel = t.get("relationships") if isinstance(t, dict) else None
                    if not isinstance(rel, dict):
                        continue
                    args = rel.get("arguments") if isinstance(rel.get("arguments"), dict) else rel
                    to = re.search(r"ref\(\s*['\"]([^'\"]+)['\"]\s*\)", str(args.get("to") or ""))
                    if to:
                        out.append((m.get("name"), col.get("name"), to.group(1), args.get("field")))
    return out


def links(w: M.World) -> dict:
    """{"built": [(source id, table)], "points": [{from, col, to, tocol, by, why}]} -- tables are the
    World's table dicts."""
    built = [(sid, t) for t in w.tables for sid in t["sources"]]
    alone, using = {}, {}
    for t in sorted(w.tables, key=lambda t: t["name"]):
        if len(t["sources"]) == 1:
            alone.setdefault(t["sources"][0], t)
        for sid in t["sources"]:
            using.setdefault(sid, []).append(t)
    for sid, ts in using.items():                                  # else the one table built from it
        if sid not in alone and len(ts) == 1:
            alone[sid] = ts[0]
    points, seen = [], set()

    def add(frm, col, to, tocol, by, why):
        if frm is None or to is None or frm["table"] == to["table"]:
            return
        k = (frm["table"], to["table"], col or "")
        if k not in seen:
            seen.add(k)
            points.append({"from": frm, "col": col, "to": to, "tocol": tocol, "by": by, "why": why})

    for t in w.tables:
        for ref in (w.contracts.get(t["pipeline_id"]) or {}).get("references") or []:
            child = ref.get("child") or {}
            if child.get("source") and child["source"] not in t["sources"]:
                continue                                              # the check is not about this table's rows
            for par in ref.get("parent") or []:
                add(t, child.get("column"), alone.get(par.get("source")), par.get("column"), "check",
                    str(ref.get("description") or ""))
    for model, col, to, tocol in _dbt_relationships(w.root):
        add(w.table(model or ""), col, w.table(to), tocol, "dbt", "")
    return {"built": built, "points": points}


def _sources(w: M.World, built) -> list:
    ids = []
    for s in w.sources:
        ids.append(s["id"])
    for sid, _ in built:
        if sid not in ids:
            ids.append(sid)
    return ids


def pick_of(query: dict) -> tuple[str, str]:
    p = (query.get("pick") or [""])[0]
    kind, _, ident = p.partition(":")
    return (kind, ident) if kind in ("t", "s") and ident else ("", "")


def chosen(w: M.World, L: dict, kind: str, ident: str) -> tuple[set, set, list, list]:
    """(source ids, table names, built lines, points lines) to draw for the pick (all when none)."""
    built, points = L["built"], L["points"]
    if kind == "t":
        b = [(s, t) for s, t in built if t["table"] == ident]
        p = [x for x in points if ident in (x["from"]["table"], x["to"]["table"])]
    elif kind == "s":
        b = [(s, t) for s, t in built if s == ident]
        p = []
    else:
        b, p = built, points
    srcs = {s for s, _ in b} | ({ident} if kind == "s" else set())
    tabs = {t["table"] for _, t in b} | {x["from"]["table"] for x in p} | {x["to"]["table"] for x in p} | (
        {ident} if kind == "t" else set())
    return srcs, tabs, b, p


# ------------------------------------------------------------------ drawing
def _cut(text: str) -> str:
    return text if len(text) <= NAME_MAX else text[:NAME_MAX - 1].rstrip() + "…"


def _addr(here_q: dict, pick: str) -> str:
    q = {k: v for k, v in here_q.items() if k not in ("pick", "offset", "part", "all", "msg", "err")}
    if pick:
        q["pick"] = [pick]
    return K.url("/data", q) + "#relate"


def _order(w, src_ids, tabs, b, p):
    """Tables by name; sources next to the tables they build (by the middle of those tables)."""
    tlist = sorted((t for t in w.tables if t["table"] in tabs), key=lambda t: t["name"].lower())
    tpos = {t["table"]: i for i, t in enumerate(tlist)}
    uses = {}
    for s, t in b:
        uses.setdefault(s, []).append(tpos.get(t["table"], 0))
    slist = sorted(src_ids, key=lambda s: (sum(uses.get(s, [0])) / max(1, len(uses.get(s, [0]))), w.source_name(s).lower()))
    return slist, tlist


def svg(w: M.World, L: dict, query: dict, kind: str, ident: str) -> str:
    srcs, tabs, b, p = chosen(w, L, kind, ident)
    slist, tlist = _order(w, srcs, tabs, b, p)
    rows = max(len(slist), len(tlist), 1)
    # a short list is drawn in the middle of the taller one
    s_off = (rows - len(slist)) * STEP / 2
    t_off = (rows - len(tlist)) * STEP / 2
    sy = {s: TOP + s_off + i * STEP for i, s in enumerate(slist)}
    ty = {t["table"]: TOP + t_off + i * STEP for i, t in enumerate(tlist)}
    h = TOP + rows * STEP + 6
    mid = BOX_H / 2
    out = [f'<svg class="erd map{" all" if not kind else ""}" viewBox="0 0 {W_} {h:.0f}" role="img" aria-labelledby="relate-title">'
           '<title id="relate-title">How the tables relate</title>'
           f'<text class="sub" x="{SRC_X}" y="16">Sources</text><text class="sub" x="{TAB_X}" y="16">Tables</text>']
    for s, t in b:
        y1, y2 = sy[s] + mid, ty[t["table"]] + mid
        x1, x2 = SRC_X + BOX_W, TAB_X
        out.append(f'<path class="bf" d="M{x1} {y1:.1f} C {x1 + 90} {y1:.1f}, {x2 - 90} {y2:.1f}, {x2} {y2:.1f}"/>')
    right = TAB_X + BOX_W
    pairs = {}
    for x in p:
        pairs.setdefault((x["from"]["table"], x["to"]["table"]), x)
    for x in pairs.values():
        y1, y2 = ty[x["from"]["table"]] + mid, ty[x["to"]["table"]] + mid
        bulge = min(W_ - right - 14, 30 + abs(y2 - y1) * 0.35)
        out.append(f'<path class="pt" d="M{right} {y1:.1f} C {right + bulge:.0f} {y1:.1f}, {right + bulge:.0f} {y2:.1f}, '
                   f'{right + 7} {y2:.1f}"><title>{e(x["from"]["name"])} points to {e(x["to"]["name"])}</title></path>'
                   f'<path class="ah" d="M{right + 7} {y2 - 4:.1f} L{right} {y2:.1f} L{right + 7} {y2 + 4:.1f}"/>')

    def box(x, y, name, pick, on):
        return (f'<a href="{e(_addr(query, pick))}" aria-label="{e(name)}"><rect{" class=" + chr(34) + "f" + chr(34) if on else ""} '
                f'x="{x}" y="{y:.1f}" width="{BOX_W}" height="{BOX_H}" rx="7"><title>{e(name)}</title></rect>'
                f'<text x="{x + 11}" y="{y + 17.5:.1f}">{e(_cut(name))}</text></a>')
    for s in slist:
        out.append(box(SRC_X, sy[s], w.source_name(s), f"s:{s}", kind == "s" and s == ident))
    for t in tlist:
        out.append(box(TAB_X, ty[t["table"]], t["name"], f"t:{t['table']}", kind == "t" and t["table"] == ident))
    out.append("</svg>")
    return "".join(out)


def zoomable(map_svg: str) -> str:
    """The map with zoom (brief X3, 1.7): zoom in, zoom out and fit buttons; drag to pan, pinch on a
    touch screen, Ctrl or Cmd with the scroll wheel (a plain scroll still scrolls the page); the keys
    + - 0 and the arrows when the map has the focus. app.js does it by changing the drawing's
    viewBox; without it the map is drawn whole, as before. A new pick loads the page: it is "fit"."""
    bar = ('<div class="zbar" role="group" aria-label="Zoom the map">'
           f'<button class="btn sm ghost" type="button" data-z="in" aria-label="Zoom in">{K.icon("plus")}</button>'
           f'<button class="btn sm ghost" type="button" data-z="out" aria-label="Zoom out">{K.icon("minus")}</button>'
           f'<button class="btn sm ghost" type="button" data-z="fit" aria-label="Fit the whole map">{K.icon("fit")}Fit</button>'
           '<span class="zhint faint">Drag to move · Ctrl or ⌘ and scroll to zoom</span></div>')
    return (f'<div class="mapzoom" data-zoom>{bar}<div class="zview" tabindex="0" '
            f'aria-label="The map. Plus and minus zoom, the arrows move it, 0 fits it.">{map_svg}</div></div>')


def _by(xs: list, w: M.World) -> str:
    names = [w.column_name("table", x["from"]["table"], x["col"]) for x in xs if x.get("col")]
    dbt = any(x["by"] == "dbt" for x in xs)
    return (f" by {', '.join(dict.fromkeys(names))}" if names else "") + (" (checked by a dbt test)" if dbt else "")


def as_list(w: M.World, L: dict, query: dict, kind: str, ident: str) -> str:
    """The picked item's links, as rows (a phone; and for anyone who reads rather than looks)."""
    if not kind:
        return K.empty("Pick a table or a source to see its links.")
    srcs, tabs, b, p = chosen(w, L, kind, ident)
    rows = []
    if kind == "s":
        for _, t in b:
            rows.append(K.row(t["name"], "built from " + w.source_name(ident), "", href=_addr(query, f"t:{t['table']}")))
        return K.rows(rows) if rows else K.empty("No table is built from it yet.")
    for s, _ in b:
        rows.append(K.row(w.source_name(s), "a source it is built from", "", href=_addr(query, f"s:{s}")))
    out_, in_ = {}, {}
    for x in p:
        if x["from"]["table"] == ident:
            out_.setdefault(x["to"]["table"], []).append(x)
        else:
            in_.setdefault(x["from"]["table"], []).append(x)
    for other, xs in out_.items():
        rows.append(K.row(xs[0]["to"]["name"], "a table it points to" + _by(xs, w), "", href=_addr(query, f"t:{other}")))
    for other, xs in in_.items():
        rows.append(K.row(xs[0]["from"]["name"], "points to it" + _by(xs, w), "", href=_addr(query, f"t:{other}")))
    return K.rows(rows) if rows else K.empty("No links.")


def card(w: M.World, eng: bool, query: dict) -> str:
    L = links(w)
    if not w.tables:
        return K.section("How tables relate", K.empty("No table yet.", "Tables appear here once the setup conversation has built them."),
                         hid="relate")
    kind, ident = pick_of(query)
    if kind == "t" and not w.table(ident) or kind == "s" and ident not in {s for s, _ in L["built"]} | {s["id"] for s in w.sources}:
        kind, ident = "", ""                                          # an unknown pick shows everything
    pick = f"{kind}:{ident}" if kind else ""
    opts = [("", "Everything")]
    opts += [(f"t:{t['table']}", "Table: " + t["name"]) for t in sorted(w.tables, key=lambda t: t["name"].lower())]
    opts += [(f"s:{s}", "Source: " + w.source_name(s)) for s in sorted(_sources(w, L["built"]), key=lambda s: w.source_name(s).lower())]
    keep = {k: v[0] for k, v in query.items() if k in ("tab", "q", "status", "from") and v and v[0]}
    picker = (f'<form method="get" action="/data#relate" class="filters" data-autosubmit>{K.hidden(keep)}'
              + K.select("pick", "Show", opts, pick)
              + '<noscript><button class="btn sm" type="submit">Show</button></noscript>'
              + (f'<a class="btn sm ghost" href="{e(_addr(query, ""))}">Show everything</a>' if pick else "")
              + "</form>")
    key = ('<div class="mapkey"><span><i class="bf"></i>built from: a source to a table made from it</span>'
           '<span><i class="pt"></i>points to: a table to a reference table it names, checked by a rule</span></div>')
    none = "" if L["points"] else '<p class="faint">No table points to another yet: links appear once a table\'s rules name a reference table.</p>'
    said = ""
    if kind == "t":
        said = f"{w.table(ident)['name']}: its sources, the tables it points to, and the tables that point to it."
    elif kind == "s":
        said = f"{w.source_name(ident)}: the tables built from it."
    body = (f'<div class="bd vstack">{picker}{key}{none}'
            + (f'<p class="muted">{e(said)}</p>' if said else "")
            + f'<div class="mapwide">{zoomable(svg(w, L, query, kind, ident))}</div>'
            + f'<div class="mapnarrow">{as_list(w, L, query, kind, ident)}</div></div>')
    n_pairs = len({(x["from"]["table"], x["to"]["table"]) for x in L["points"]})
    sub = f"{W.count(len(w.tables), 'table')} · {W.count(n_pairs, 'points-to link')}, each from a check"
    return K.section("How tables relate", body, sub=sub, hid="relate", open_=bool(pick))
