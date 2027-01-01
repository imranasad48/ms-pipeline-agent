"""What a proposed change does to the tables, in numbers (brief AC2, stage 3).

That a change was tested says that it loads and does what it declares. Whether it is right for the business only the
owner knows, and for that they need its cost: how many rows it takes out, sets aside or changes, in which tables, and
how much money, or whatever the tables add up, goes with them. Everything here is counted from the tables the test
loads built and from the files themselves. Nothing is taken from what the agent wrote.

    tables    every table that reads the source: rows gone, come and changed against the one in use, in how many rows each
              column has another value, and the totals that are no longer the same
    aside     every rule the change adds that sets rows aside: how many of each delivered file, what they add up to, and
              whether a file holds more of them than the rule allows (then the load stops)
    counted   who counts those rows as real today: the tables that total them, the charts and the alerts on them
    later     the same rule on every file that was delivered while the change waits (``follow``, asked by the service)

Only numbers that can be added up are: a column that some table, chart or alert of this workspace totals."""
from __future__ import annotations

import json
from pathlib import Path

from ..contracts import rowrules as RR

FILE, FILES_READ = "consequences.json", 12        # files opened again for the amounts in them: the ones with the most such rows


# ------------------------------------------------------------------ which numbers add up
def _made(settings) -> dict:
    """{pipeline: {column: {"how", "of"}}} of every table of the workspace (dbt/figures.py, kept with its last load)."""
    from ..dbt import derived as DV
    folder = settings.contracts_dir or settings.live_path("contracts/x.yaml").parent
    out = {}
    for c in sorted(Path(folder).glob("*.yaml")):
        try:
            out[c.stem] = (DV.of(settings.warehouse_db, c.stem) or {}).get("made") or {}
        except Exception:                                      # noqa: BLE001  (not known: then nothing is added up for it)
            out[c.stem] = {}
    return out


def _charts(root) -> list:
    """[(dashboard, chart)] of the dashboards in use."""
    from ..dashboards import definition as D
    try:
        return [(d, c) for d in D.all_(root) if d.get("status") == "live" for c in d.get("charts") or []]
    except Exception:                                          # noqa: BLE001
        return []


def _rules(root) -> list:
    from .. import business as B
    try:
        return B.load(root).get("rules") or []
    except Exception:                                          # noqa: BLE001
        return []


def added_up(made: dict, charts: list, tables: dict) -> tuple:
    """({pipeline: its columns whose numbers add up}, {(source, column)} that some table or chart adds up).
    ``tables``: {table: pipeline}."""
    from ..dbt.figures import ROW, TOTAL
    asked = {(tables.get(str(c.get("table"))), str((c.get("measure") or {}).get("column"))) for _, c in charts
             if (c.get("measure") or {}).get("kind") == "sum"}
    delivered = {tuple(f["of"]) for cols in made.values() for f in cols.values() if f["how"] == TOTAL and f.get("of")}
    delivered |= {tuple(f["of"]) for pid, cols in made.items() for c, f in cols.items() if f["how"] == ROW and f.get("of") and (pid, c) in asked}
    mine = {pid: {c for c, f in cols.items() if f["how"] == TOTAL or (pid, c) in asked or
                  (f["how"] == ROW and f.get("of") and tuple(f["of"]) in delivered)} for pid, cols in made.items()}
    return mine, delivered


# ------------------------------------------------------------------ a table, before and after
def _differs(a, b) -> bool:
    return abs(float(a) - float(b)) > 1e-6 * max(1.0, abs(float(a)), abs(float(b)))


def of_table(pid: str, table: str, cmp_: dict, adds: set) -> dict:
    """One table of the comparison (storage/workspace.py compare), as what it costs."""
    gone, come = int(cmp_.get("removed") or 0), int(cmp_.get("added") or 0)
    return {"pipeline": pid, "table": table, "rows_before": cmp_.get("live_rows"), "rows_after": cmp_.get("test_rows"),
            "gone": gone, "come": come, "changed": int(cmp_.get("changed") or 0), "named": bool(cmp_.get("key")),
            "cells": {c: n for c, n in sorted((cmp_.get("cells") or {}).items(), key=lambda x: -x[1])},
            "columns_added": cmp_.get("columns_added") or [], "columns_removed": cmp_.get("columns_removed") or [],
            "totals": [{"column": f["column"], "before": f["total_live"], "after": f["total_test"]} for f in cmp_.get("figures") or []
                       if f["column"] in adds and _differs(f["total_live"], f["total_test"])]}


# ------------------------------------------------------------------ the rows a rule sets aside
def _specs(settings, root: Path, pid: str) -> dict:
    from ..detection.manifest import load_manifest
    return {s.source_id: s for s in load_manifest(root / "contracts" / f"{pid}.yaml", settings.detection_config()).sources}


def new_rules(originals: Path, staging: Path, pids: list) -> list:
    """The rules that set rows aside which the change brings, each once: {"id", "source", ..., "tables": its pipelines}."""
    import yaml
    out: dict = {}
    for pid in pids:
        a, b = ((yaml.safe_load(p.read_text()) or {}) if p.is_file() else {} for p in (r / "contracts" / f"{pid}.yaml" for r in (originals, staging)))
        was = {json.dumps(r, sort_keys=True, default=str) for r in a.get("quarantine") or []}
        for r in b.get("quarantine") or []:
            if isinstance(r, dict) and json.dumps(r, sort_keys=True, default=str) not in was:
                k = json.dumps({x: v for x, v in r.items() if x not in ("id", "description")}, sort_keys=True, default=str)
                out.setdefault(k, {**r, "tables": []})["tables"].append(pid)
    return list(out.values())


def in_file(settings, spec, rule: dict, rel: str, adds: set) -> dict:
    """What a rule takes out of one delivered file: {"file", "rows", "of", "totals", "stops"}."""
    from ..detection.readers import profile_file
    from ..detection.schedule import _slot
    tokens = tuple(settings.detection_config()["nulls"]["null_tokens"])
    prof = profile_file(_slot(spec, settings.data_root, rel, None, None), spec, tokens)
    recs = prof.records or []
    at = sorted(prof.corrupt_lines) if rule["rule"] == "unparseable" else sorted(RR.select(rule, recs, tokens))
    totals = {} if rule["rule"] == "unparseable" else {
        c: sum(x for i in at if (x := RR.as_number(recs[i].get(c))) is not None) for s, c in sorted(adds) if s == spec.source_id and c != "*"}
    most = rule.get("max_fraction")
    return {"file": rel, "rows": len(at), "of": len(recs), "totals": {c: v for c, v in totals.items() if v},
            "stops": bool(recs and most is not None and len(at) > float(most) * len(recs))}


def _aside(settings, case, rules: list, adds: set) -> list:
    """Each new rule on the files that are there. The test load of all the files has counted them; the files with
    the most of them are read again for what those rows add up to."""
    from ..detection.schedule import listing
    from .checks import trial
    from .triage import quarantined
    out = []
    for r in rules:
        pid = r["tables"][0]
        one = case if pid == case.pipeline_id else case.of(pid)
        rec = {"rule": r, "source": r["source"], "rows": 0, "files": [], "totals": {}, "looked_at": [], "text": str(r.get("description") or "")}
        out.append(rec)
        try:
            spec = _specs(settings, case.staging, pid)[r["source"]]
            there = [f for f, _ in listing(spec, settings.data_root, {})]
            rec["looked_at"] = there
            got = {k.split("#", 1)[0]: len(v.get("rows") or v.get("lines") or []) for k, v in quarantined(
                trial(settings, one.work, "preview" if one is case else f"preview_{pid}"), pid).items()}
            hit = sorted((f for f in there if got.get(f)), key=lambda f: -got[f])[:FILES_READ] or [f for f in there if f in {
                x.split("#", 1)[0] for x in case.affected_files}]
            rec["files"] = sorted((in_file(settings, spec, r, f, adds) for f in hit), key=lambda x: x["file"])
            rec["rows"] = max(sum(got.get(f, 0) for f in there), sum(x["rows"] for x in rec["files"]))
            rec["all_read"] = len(hit) >= sum(1 for f in there if got.get(f))
            for x in rec["files"]:
                for c, v in x["totals"].items():
                    rec["totals"][c] = rec["totals"].get(c, 0) + v
        except Exception as ex:                                # noqa: BLE001  (said, never left out)
            rec["unknown"] = f"{type(ex).__name__}: {str(ex)[:200]}"
    return out


# ------------------------------------------------------------------ the whole
def work_out(settings, case, compare: dict, others: dict) -> dict:
    """The consequences of the change of ``case``, kept beside it. ``compare``: its own table against the one in use,
    ``others``: {pipeline: the same} for the other tables that read the source."""
    from . import triage as T
    pids = [case.pipeline_id, *case.others]
    names = {}
    for p in pids:
        try:
            names[p] = T.destination(case.staging / "contracts" / f"{p}.yaml")[0]
        except (OSError, KeyError, TypeError):
            continue
    root = getattr(settings, "workspace_root", None)
    charts, alerts = _charts(root) if root else [], _rules(root) if root else []
    mine, delivered = added_up(_made(settings), charts, {t: p for p, t in names.items()})
    tables = [of_table(p, names[p], c, mine.get(p) or set()) for p, c in {case.pipeline_id: compare or {}, **(others or {})}.items() if p in names and c]
    aside = _aside(settings, case, new_rules(case.originals, case.staging, pids), delivered)
    less = {t["table"] for t in tables if t["gone"] or t["changed"]} | {names[p] for r in aside if r["rows"] for p in r["rule"]["tables"] if p in names}
    summed = {t["table"] for t in tables if t["table"] in less and any(x["after"] < x["before"] for x in t["totals"])}
    doc = {"tables": tables, "aside": aside, "adds": sorted(map(list, delivered)), "later": [],
           "counted": {"tables": sorted(summed),
                       "charts": [{"title": c.get("title"), "dashboard": d.get("title"), "table": c.get("table")} for d, c in charts
                                  if c.get("table") in less and (c.get("measure") or {}).get("kind") in ("sum", "count", "avg", "count_distinct", "share")],
                       "alerts": [{"id": r.get("id"), "name": r.get("name"), "table": r.get("table")} for r in alerts if r.get("table") in less]}}
    (case.root / FILE).write_text(json.dumps(doc, indent=1, default=str))
    return doc


def read(folder) -> dict:
    try:
        got = json.loads((Path(folder) / FILE).read_text())
        return got if isinstance(got, dict) else {}
    except (OSError, ValueError):
        return {}


def takes_out(doc: dict) -> bool:
    """Does the change take rows out of what the tables hold or would hold?"""
    return any(a["rows"] for a in doc.get("aside") or []) or any(t["gone"] > t["come"] for t in doc.get("tables") or [])


# ------------------------------------------------------------------ the deliveries that follow
def follow(settings, proposal_ids: list) -> int:
    """Every waiting change that sets rows aside by a rule is held against the files delivered since: what would the same
    rule do to them? How many files were looked at. The change's page shows it while the owner decides."""
    from ..detection.schedule import listing
    from .proposals import proposal_dir
    n = 0
    for pid in proposal_ids:
        try:
            root = proposal_dir(settings, pid)
            doc = read(root)
            adds, changed = {tuple(x) for x in doc.get("adds") or []}, False
            for a in doc.get("aside") or []:
                if a["rule"]["rule"] not in (*RR.ROW_RULES, "unparseable"):
                    continue
                spec = _specs(settings, root / "staging", a["rule"]["tables"][0])[a["source"]]
                done = {*a["looked_at"], *(x["file"] for x in doc["later"] if x["rule"] == a["rule"].get("id"))}
                for rel in [f for f, _ in listing(spec, settings.data_root, {}) if f not in done]:
                    doc["later"].append({**in_file(settings, spec, a["rule"], rel, adds), "rule": a["rule"].get("id")})
                    n, changed = n + 1, True
            if changed:
                tmp = root / (FILE + ".new")
                tmp.write_text(json.dumps(doc, indent=1, default=str))
                tmp.replace(root / FILE)
        except (SystemExit, Exception) as ex:                  # noqa: BLE001  (asked again at the next look)
            print(f"[consequences] {pid}: {type(ex).__name__}: {str(ex)[:200]}")
    return n


# ------------------------------------------------------------------ in words
def _n(v) -> str:
    v = round(float(v), 2)
    return f"{int(v):,}" if v == int(v) else f"{v:,.2f}"


def _joined(items: list) -> str:
    items = [str(x) for x in items]
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " and " + items[-1] if items else ""


def words(doc: dict, table_of=lambda t: t, source_of=lambda s: s) -> dict:
    """{"first": what has to be read first ("" when no row is taken out that something counts), "lines": what it does to
    what is loaded, "later": what the same rule does to the files that came since}."""
    from ..dashboard.ui import words as W
    if not doc:
        return {"first": "", "lines": [], "later": []}
    lines, later, first = [], [], ""
    col = lambda c: f"“{W.name(c)}”"                                                       # noqa: E731
    rows = sum(a["rows"] for a in doc["aside"]) or max((t["gone"] - t["come"] for t in doc["tables"]), default=0)
    counted = doc.get("counted") or {}
    less = [(t, x) for t in doc["tables"] for x in t["totals"] if x["after"] < x["before"] and (t["gone"] > t["come"] or rows and not t["come"])]
    amounts = [f"{_n(v)} of {col(c)}" for a in doc["aside"] for c, v in a["totals"].items() if v > 0][:3] or \
        list(dict.fromkeys(f"{_n(x['before'] - x['after'])} of {col(x['column'])}" for _, x in less))[:3]
    if takes_out(doc) and rows > 0:
        who = ([f"the totals of {_joined([table_of(t) for t in counted['tables']])}"] if counted.get("tables") else []) \
            + ([f"the chart{'s' if len(counted['charts']) > 1 else ''} " + _joined([f"“{c['title']}”" for c in counted["charts"]])] if counted.get("charts") else []) \
            + ([f"the alert{'s' if len(counted['alerts']) > 1 else ''} " + _joined([f"“{r['name']}”" for r in counted["alerts"]])] if counted.get("alerts") else [])
        if who or amounts:
            first = (f"This change takes {W.count(rows, 'row')} out" + (f", with {_joined(amounts)}" if amounts else "") + ". "
                     + (f"Today {_joined(who)} take{'s' if len(who) == 1 and who[0].startswith('the alert ') else ''} such rows as real. " if who else "")
                     + "If they are real, every one of those figures is too low after it.")
    for a in doc["aside"]:
        if a.get("unknown"):
            lines.append(f"What the rule sets aside in {source_of(a['source'])} could not be counted: {a['unknown']}.")
            continue
        most = a["rule"].get("max_fraction")
        lines.append(f"The rule sets {W.count(a['rows'], 'row')} of {source_of(a['source'])} aside in the {W.count(len(a['looked_at']), 'file')} delivered so far"
                     + (": " + "; ".join(f"{_n(x['rows'])} of {W.count(x['of'], 'row')} in {Path(x['file']).name}" for x in a["files"][:6]) if a["files"] else "")
                     + (f". In all they hold {_joined([f'{_n(v)} of {col(c)}' for c, v in a['totals'].items()])}" if a["totals"] and a.get("all_read", True) else "") + "."
                     + (f" It stays for every later file, and stops the load of one in which it meets more than {float(most) * 100:g}% of the rows." if most is not None else
                        " It stays for every later file."))
        stops = [x for x in a["files"] if x["stops"]]
        if stops:
            lines.append(f"{Path(stops[0]['file']).name} holds more such rows than the rule allows: with it that load stops.")
    for t in doc["tables"]:
        name, bits = table_of(t["table"]), []
        if t["rows_before"] is None:
            lines.append(f"{name}: it is not in use yet; it would have {W.count(t['rows_after'] or 0, 'row')}.")
            continue
        if t["named"]:
            bits += [f"{W.count(t['gone'], 'row')} {'goes' if t['gone'] == 1 else 'go'}"] if t["gone"] else []
            bits += [f"{W.count(t['come'], 'row')} {'comes' if t['come'] == 1 else 'come'}"] if t["come"] else []
            bits += [f"{W.count(t['changed'], 'row')} {'holds' if t['changed'] == 1 else 'hold'} another value"
                     + (" (" + ", ".join(f"{col(c)} in {_n(n)}" for c, n in list(t["cells"].items())[:6]) + ")" if t["cells"] else "")] if t["changed"] else []
        else:
            both = min(t["gone"], t["come"])
            bits += [f"{W.count(t['gone'] - both, 'row')} {'goes' if t['gone'] - both == 1 else 'go'}"] if t["gone"] > both else []
            bits += [f"{W.count(t['come'] - both, 'row')} {'comes' if t['come'] - both == 1 else 'come'}"] if t["come"] > both else []
            bits += [f"{W.count(both, 'row')} {'holds' if both == 1 else 'hold'} another value"] if both else []
        bits += [f"it gains {_joined([col(c) for c in t['columns_added']])}"] if t["columns_added"] else []
        bits += [f"it loses {_joined([col(c) for c in t['columns_removed']])}"] if t["columns_removed"] else []
        bits += [f"the total of {col(x['column'])} goes from {_n(x['before'])} to {_n(x['after'])}" for x in t["totals"][:5]]
        lines.append(f"{name}: " + ("; ".join(bits) if bits else "nothing changes in what it holds") + ".")
    for x in doc.get("later") or []:
        later.append(f"{Path(x['file']).name}: the same rule would set {W.count(x['rows'], 'row')} of {_n(x['of'])} aside"
                     + (f", with {_joined([f'{_n(v)} of {col(c)}' for c, v in list(x['totals'].items())[:3]])}" if x["totals"] and x["rows"] else "") + "."
                     + (" That is more than it allows, so the load of this file would stop." if x["stops"] else ""))
    return {"first": first, "lines": lines, "later": later}
