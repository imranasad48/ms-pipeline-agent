"""Compare every chart of a live dashboard as GRAFANA shows it with an INDEPENDENT computation
(brief X3, stage 5): the panel's data is asked of Grafana itself (its /api/ds/query, the same query its
panel sends, through the Infinity source and the workspace's reporting endpoint); the independent
number is worked out with pandas from the live ready tables, read-only, without the chart compiler, through
the storage's own reader: a LOCAL workspace's file, or (brief X4) a BigQuery workspace's read copy, fetched
with the row-listing API when BigQuery's record of the table differs (no query, nothing billed). On
BigQuery it also prints what BigQuery billed while it ran (Grafana's panel queries), from BigQuery's own
list of jobs.

    ../.venv/bin/python tools/dashboard_compare.py <workspace> <dashboard id> [--grafana http://localhost:3000]

Prints one line per chart and writes <workspace>/dashboards/compare_<id>.json.
"""
from __future__ import annotations

import argparse
import json
import sys
import urllib.request
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def grafana_rows(base: str, gdash: dict, panel: dict) -> list:
    import datetime as dt

    def ms(x):                                 # an instant with its zone, as Grafana's API takes it
        return str(int(dt.datetime.fromisoformat(x.replace("Z", "+00:00")).timestamp() * 1000))
    t0, t1 = ms(gdash["time"]["from"]), ms(gdash["time"]["to"])
    body = {"queries": [dict(panel["targets"][0], datasource=panel["datasource"], refId="A")], "from": t0, "to": t1}
    req = urllib.request.Request(base.rstrip("/") + "/api/ds/query", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=120) as r:
        out = json.loads(r.read().decode())
    frames = out["results"]["A"].get("frames") or []
    if not frames:
        return []
    fields = frames[0]["schema"]["fields"]
    vals = frames[0]["data"]["values"]
    # the group (time or text) first, then the number: as the chart's rows are (Grafana orders fields its own way)
    order = sorted(range(len(fields)), key=lambda i: fields[i].get("type") == "number")
    return [list(x) for x in zip(*[vals[i] for i in order])]


def table_reader(live):
    """A function: table name -> its whole frame, read-only, through the storage's own reader: a
    LOCAL workspace's file; on BigQuery the read copy beside the run record, checked against BigQuery's
    record of the table first and fetched again with the row-listing API when they differ (no query)."""
    def read(t):
        return live.read(lambda con: pd.read_sql_query(f'SELECT * FROM "{t}"', con), tables=(t,), timeout_s=120)
    return read


def independent(read, ch: dict, rng: tuple | None, links: list) -> list:
    f = read(ch["table"])
    for j in ch.get("joins") or []:
        ln = next(x for x in links if x["from"] == ch["table"] and x["to"] == j)
        ref = read(j).add_prefix(f"{j}.")
        f = f.merge(ref, left_on=ln["column"], right_on=f"{j}.{ln['to_column']}", how="left")
    for flt in ch.get("filters") or []:
        col, op, v = flt["column"], flt["op"], flt.get("value")
        x = f[col]
        num = pd.api.types.is_numeric_dtype(x)
        v = float(v) if num and v is not None and op not in ("is empty", "is not empty") else (str(v) if v is not None else v)
        xs = x if num else x.astype("string")
        f = f[{"=": xs == v, "!=": xs != v, ">": xs > v, ">=": xs >= v, "<": xs < v, "<=": xs <= v,
               "is empty": x.isna(), "is not empty": x.notna()}[op]]
    m = ch["measure"]

    def measure(g):
        k = m["kind"]
        if k == "count":
            return float(len(g))
        if k == "share":
            w = m["where"]
            x = g[w["column"]]
            num = pd.api.types.is_numeric_dtype(x)
            v = float(w["value"]) if num and w["op"] not in ("is empty", "is not empty") else str(w.get("value"))
            xs = x if num else x.astype("string")
            hit = {"=": xs == v, "!=": xs != v, ">": xs > v, ">=": xs >= v, "<": xs < v, "<=": xs <= v,
                   "is empty": x.isna(), "is not empty": x.notna()}[w["op"]]
            return 100.0 * float(hit.fillna(False).sum()) / len(g) if len(g) else None
        col = g[m["column"]]
        return float({"count_distinct": col.nunique, "sum": col.sum, "avg": col.mean, "min": col.min, "max": col.max}[k]())
    g = ch.get("group") or {}
    if not g:
        return [[measure(f)]]
    if g["by"] == "time":
        t = pd.to_datetime(f[g["column"]], errors="coerce", utc=True).dt.tz_convert(None)
        day = t.dt.normalize()
        key = {"day": day, "week": day - pd.to_timedelta(day.dt.day_of_week, unit="D"),
               "month": day.dt.to_period("M").dt.to_timestamp()}[g["grain"]].dt.strftime("%Y-%m-%d")
        if rng:
            ds = day.dt.strftime("%Y-%m-%d")
            keep = (ds >= rng[0]) & (ds <= rng[1])
            f, key = f[keep], key[keep]
        return [[k, measure(x)] for k, x in sorted(f.groupby(key), key=lambda kv: kv[0])]
    out = [[str(k), measure(x)] for k, x in f.groupby(f[g["column"]].astype("string"))]
    out.sort(key=lambda r: (-(r[1] or 0), r[0]))
    return out[: g.get("top") or len(out)]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("workspace", type=Path)
    ap.add_argument("dashboard")
    ap.add_argument("--grafana", default="http://localhost:3000")
    a = ap.parse_args()
    from pipeline_agent import workspace as W
    from pipeline_agent.dashboards import definition as D
    from pipeline_agent.dashboards import grafana as GF
    ws = W.load(a.workspace)
    doc = D.load(ws.root, a.dashboard)
    gdash = json.loads((GF.dashboards_dir(ws.root) / f"{a.dashboard}.json").read_text())
    with urllib.request.urlopen(a.grafana.rstrip("/") + f"/api/dashboards/uid/{gdash['uid']}", timeout=30) as r:
        served = json.loads(r.read().decode())["dashboard"]                # what Grafana itself holds
    from pipeline_agent.runtime.storage import workspace as SW
    import datetime as dt
    live = SW.live(ws)                                                 # the live ready layer, read-only
    read = table_reader(live)
    began = dt.datetime.now(dt.timezone.utc)
    links = []
    if any(c.get("joins") for c in doc["charts"]):
        from pipeline_agent.dashboard.data import Paths
        from pipeline_agent.dashboard.ui import model as M
        from pipeline_agent.dashboard.ui import relmap as RM
        w = M.world(Paths.from_workspace(ws))
        links = [{"from": x["from"]["table"], "column": x["col"], "to": x["to"]["table"], "to_column": x["tocol"]}
                 for x in RM.links(w)["points"]]
    rng = (gdash["time"]["from"][:10], gdash["time"]["to"][:10])
    results = []
    by_title = {p["title"]: p for p in served["panels"]}
    for ch in doc["charts"]:
        p = by_title[ch["title"]]
        got = grafana_rows(a.grafana, served, p)
        timeish = (ch.get("group") or {}).get("by") == "time"
        want = independent(read, ch, rng if timeish else None, links)
        if timeish:              # Grafana gives the time as epoch ms: its day in the WORKSPACE's time zone
            from pipeline_agent.dashboards import fmt as F
            got = [[F.stamp_day(r[0], ws.timezone), r[1]] for r in got]
        same = len(got) == len(want) and all(
            [str(x) for x in g[:-1]] == [str(x) for x in w[:-1]] and
            (g[-1] is None and w[-1] is None or abs(float(g[-1]) - float(w[-1])) <= 1e-6 * max(1.0, abs(float(w[-1]))))
            for g, w in zip(got, want))
        results.append({"chart": ch["id"], "title": ch["title"], "kind": ch["kind"], "grafana_rows": len(got),
                        "independent_rows": len(want), "same": same, "grafana_first": got[:3], "independent_first": want[:3]})
        print(f"{ch['id']:<4} {ch['title'][:40]:<40} {ch['kind']:<7} grafana {len(got):>4} rows  independent {len(want):>4} rows  "
              f"{'SAME' if same else 'DIFFERENT'}  e.g. {got[:1]} vs {want[:1]}")
    use = live.query_use(began) if hasattr(live, "query_use") else None
    if use is not None:                  # BigQuery's own count of the queries run while this compared
        print(f"BigQuery while comparing: {use['queries']} quer{'y' if use['queries'] == 1 else 'ies'}, "
              f"{use['bytes_billed']} bytes billed, {use['bytes_processed']} bytes processed (the independent "
              "side read its tables with the row-listing API: no query)")
    out = D.folder(ws.root) / f"compare_{a.dashboard}.json"
    out.write_text(json.dumps({"dashboard": a.dashboard, "range": rng, "charts": results, "bigquery_use": use},
                              indent=1, default=str))
    print(f"written: {out}")
    return 0 if all(r["same"] for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
