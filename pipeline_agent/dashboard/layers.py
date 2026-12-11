"""The tables of a dbt pipeline, layer by layer, on its page (docs/dbt.md): what it keeps in raw,
cleaned and ready, how many rows each held at its last load, and what is built from what as dbt
itself describes it. Read from the storages' own records on this machine: nothing is asked of a
warehouse to draw the page."""
from __future__ import annotations

import json

from html import escape as e

from .layout import code, fmt_int, table


def tables_of(ws, pid: str) -> dict | None:
    """{"tables": [{"layer", "table", "rows", "loaded_at"}], "lineage": {...} | None, "cost": {...} | None};
    None when the pipeline is not a dbt pipeline."""
    from ..contracts import kinds as K
    from ..contracts import shared as SH
    from ..runtime.storage import watch as WC
    from ..runtime.storage import workspace as SW
    try:
        raw = SH.load(ws.contracts / f"{pid}.yaml") or {}
    except Exception:                                         # noqa: BLE001  (a page never fails on a contract)
        return None
    if not K.is_dbt(raw):
        return None
    rows = []
    for layer in SW.LAYERS:
        st = SW.live(ws, layer)
        try:
            exp = WC.expectations(st) if st.exists() else {}
        except Exception:                                     # noqa: BLE001
            exp = {}
        for t in K.tables(raw)[layer]:
            x = exp.get(t) or {}
            rows.append({"layer": layer, "table": t, "rows": x.get("rows"), "loaded_at": x.get("loaded_at")})
    lineage, cost = None, None
    ready = SW.live(ws)
    if ready.exists():
        def q(con):
            have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            lin = con.execute("SELECT doc_json FROM _pa_dbt_lineage WHERE pipeline_id=?", (pid,)).fetchone() \
                if "_pa_dbt_lineage" in have else None
            c = con.execute("SELECT run_id, engine, queries, bytes_processed, bytes_billed, seconds FROM _pa_run_cost "
                            "WHERE pipeline_id=? ORDER BY recorded_at DESC LIMIT 1", (pid,)).fetchone() \
                if "_pa_run_cost" in have else None
            return lin, c
        try:
            lin, c = ready.read(q, timeout_s=10)
            lineage = json.loads(lin[0]) if lin else None
            cost = dict(zip(("run_id", "engine", "queries", "bytes_processed", "bytes_billed", "seconds"), c)) if c else None
        except Exception:                                     # noqa: BLE001
            pass
    return {"tables": rows, "lineage": lineage, "cost": cost}


def tables_card(root, pid: str) -> str:
    if not root:
        return ""
    try:
        from .. import workspace as W
        d = tables_of(W.load(root), pid)
    except Exception:                                         # noqa: BLE001  (a card never fails the page)
        return ""
    if d is None:
        return ""
    holds = {"raw": "as delivered", "cleaned": "typed, one per source", "ready": "what people use"}
    body = table(["layer", "table", "rows at its last load", "last load (UTC)"],
                 [[f"{x['layer']} ({holds[x['layer']]})", code(x["table"]),
                   fmt_int(x["rows"]) if x["rows"] is not None else "not loaded yet",
                   str(x["loaded_at"] or "")[:19].replace("T", " ")] for x in d["tables"]], num={2})
    out = ('<section class="card"><h2>Tables</h2><p class="muted">This pipeline is built by dbt: Python lands each '
           "source in raw exactly as delivered, and dbt builds everything after. Nothing in cleaned or ready changes "
           "unless every test of a run passed.</p>" + body)
    if d["lineage"]:
        deps = [[code(n["table"] or n["name"]), n["layer"],
                 ", ".join(n["depends_on"]) or "the delivered files"]
                for n in d["lineage"]["nodes"] if n.get("table")]
        out += ("<details><summary>What is built from what (as dbt describes it)</summary>"
                + table(["table", "layer", "built from"], deps) + "</details>")
    c = d["cost"]
    if c:
        out += (f'<p class="chart-note">The last build ran in {e(str(c["engine"]))}: {fmt_int(c["queries"] or 0)} '
                f'quer{"y" if c["queries"] == 1 else "ies"}, {fmt_int(c["bytes_billed"] or 0)} bytes billed '
                f'({fmt_int(c["bytes_processed"] or 0)} read).</p>')
    return out + "</section>"
