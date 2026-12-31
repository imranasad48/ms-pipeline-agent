"""The rows of one chart, for the reporting endpoint (brief X3, stage 2):

    GET /reporting/dashboards/<dashboard id>/charts/<chart id>[?from=YYYY-MM-DD&to=YYYY-MM-DD]

It accepts no SQL: the chart's definition (a live dashboard's, or a draft's) is compiled by the
storage layer and checked again (checks.py) before its rows are given. The rows are kept in
<workspace>/dashboards/cache until one of the chart's tables is loaded again (its identity changes),
so a dashboard left open does not spend the query allowance. Every query that does run is logged
as the dashboards' (dashboard/query.py DASHBOARDS_ACTOR), never as a person's, and on BigQuery its
job carries the label pa_actor=dashboards.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import threading
import time
from pathlib import Path

from ..runtime.storage.charts import uses_today, VERSION
from . import checks as CK
from . import definition as D

IDENTITY_TTL_S = 30.0
_ident: dict = {}
_lock = threading.Lock()
DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class NotServed(LookupError):
    """No such dashboard or chart (or not one that may be served)."""


class NotRight(RuntimeError):
    """The chart does not pass its checks on the data of now, so its figures are not shown. ``check``: the one it fails."""

    def __init__(self, reason: str, check: str):
        super().__init__(f"the chart did not pass its checks: {reason}")
        self.reason, self.check = reason, check


def _identity(live, table: str) -> str:
    key = (repr(live), table)
    with _lock:
        hit = _ident.get(key)
        if hit and time.monotonic() - hit[0] < IDENTITY_TTL_S:
            return hit[1]
    v = live.identity(table)
    with _lock:
        _ident[key] = (time.monotonic(), v)
    return v


def forget_identities() -> None:
    with _lock:
        _ident.clear()


def day_range(q_from: str, q_to: str) -> tuple | None:
    """(first, last) day from the request, or None; a malformed day is refused."""
    a, b = (q_from or "").strip()[:10], (q_to or "").strip()[:10]
    if not a and not b:
        return None
    if not (DAY.match(a) and DAY.match(b)) or a > b:
        raise ValueError("from and to are days, YYYY-MM-DD, from no later than to")
    return a, b


def find(root, did: str, cid: str) -> tuple:
    doc = D.load(root, did)
    if doc is None or doc.get("status") not in D.STATES:
        raise NotServed(f"no dashboard {did!r}")
    ch = next((c for c in doc.get("charts") or [] if c.get("id") == cid), None)
    if ch is None:
        raise NotServed(f"no chart {cid!r} in {did!r}")
    return doc, ch


def chart_rows(root, live, catalog: dict, did: str, cid: str, rng: tuple | None = None, log_db: Path | None = None,
               label: str = "dashboards", tz: str | None = None) -> dict:
    """{"dashboard", "chart", "title", "kind", "columns", "rows", "data", "cached", "as_of", "checks"}.
    ``rows`` are as the draft shows them; in ``data`` (what Grafana reads) a time group also carries
    "at": its day as an instant at midnight in the workspace's time zone ``tz`` (fmt.week_stamp), which
    Grafana reads, so that Grafana, showing the dashboard in that zone, labels it with the day the
    draft shows."""
    from . import fmt as F
    doc, ch = find(root, did, cid)
    spec = {k: v for k, v in ch.items() if k not in ("checks",)}
    tables = [ch.get("table")] + list(ch.get("joins") or [])
    idents = [_identity(live, t) for t in tables]
    known = {t: {c: [i.get("made"), i.get("within")] for c, i in (((catalog.get("tables") or {}).get(t) or {}).get("columns") or {}).items()
                 if i.get("made")} for t in tables}             # what its figures are (again.py)
    key = hashlib.sha256(json.dumps([VERSION, spec, rng, idents, known, tz or "", [catalog.get("today"), bool(catalog.get("today_over"))] if uses_today(spec) else ""], sort_keys=True, default=str).encode()).hexdigest()[:24]
    cache = D.folder(root) / "cache" / f"{did}__{cid}.json"
    try:
        hit = json.loads(cache.read_text())
        if hit.get("key") == key:
            return {**hit["out"], "cached": True}
    except (OSError, ValueError):
        pass
    r = CK.run(spec, catalog, live, day_range=rng, label=label, after_load=True)
    if log_db is not None:
        _log(log_db, r)
    if not r["passed"]:
        if r["unasked"]:
            raise RuntimeError(f"the chart could not be read: {r['reason']}")
        raise NotRight(r["reason"], next(c["id"] for c in r["checks"] if not c["passed"]))
    cols = r["columns"]
    data = [dict(zip(cols, row)) for row in r["rows"]]
    if (ch.get("group") or {}).get("by") == "time" and "group" in cols:
        for d in data:
            d["at"] = F.week_stamp(d["group"], tz) if d.get("group") else None
    elif "group" in cols:
        for d in data:
            d["group"] = F.category(d["group"])                    # what Grafana shows; ``rows`` keeps the value itself
    if ch.get("kind") == "number":                               # what Grafana shows where the whole figure has no room
        kind, unit = (ch.get("measure") or {}).get("kind"), F.currency(ch, catalog)
        for d in data:
            d["short"] = F.short(d.get("value"), unit) if F.too_long(d.get("value"), kind) else F.number(d.get("value"), kind)
    out = {"dashboard": did, "chart": cid, "title": ch.get("title"), "kind": ch.get("kind"), "columns": cols,
           "rows": r["rows"], "data": data, "cached": False, "timezone": tz or "UTC",
           "as_of": dt.datetime.now().isoformat(timespec="seconds"), "range": list(rng) if rng else None,
           "left_out": r["left_out"], "checks": [{"id": c["id"], "passed": c["passed"]} for c in r["checks"]],
           "bytes_scanned": r["bytes_scanned"]}
    try:
        cache.parent.mkdir(parents=True, exist_ok=True)
        tmp = cache.with_suffix(".tmp")
        tmp.write_text(json.dumps({"key": key, "out": out}, default=str))
        tmp.replace(cache)
    except OSError:
        pass
    return out


def cache_state(root) -> list:
    """[{dashboard, chart, at, rows}] of what is cached now (the engineer view)."""
    out = []
    for f in sorted((D.folder(root) / "cache").glob("*.json")):
        try:
            d = json.loads(f.read_text())["out"]
        except (OSError, ValueError, KeyError):
            continue
        out.append({"dashboard": d.get("dashboard"), "chart": d.get("chart"), "at": d.get("as_of"),
                    "rows": len(d.get("rows") or []), "range": d.get("range")})
    return out


def _log(log_db: Path, r: dict) -> None:
    from ..dashboard import query as Q
    res = Q.Result(status=Q.OK if r["passed"] else Q.FAILED, columns=r["columns"], rows=r["rows"],
                   message="" if r["passed"] else r["reason"][:500], duration_ms=round(r["seconds"] * 1000, 1),
                   tables=r["tables"])
    Q.record(log_db, r["sql"], res, actor=Q.DASHBOARDS_ACTOR, output="dashboard")
