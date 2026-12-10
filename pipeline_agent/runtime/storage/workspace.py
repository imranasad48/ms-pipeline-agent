"""A workspace's storage: which backend it uses, and its two areas.

workspace.yaml records the choice and where the tables are, never a key:

    storage:
      backend: bigquery                 # or local (the default)
      bigquery:
        project: my-project
        location: EU
        live_dataset: pa_<workspace>_live
        test_dataset: pa_<workspace>_test
        expiry_days: 60                 # found by `pa storage test`; absent when tables are kept

THE LIVE AREA is what scheduled and on-arrival loads write, and what every page and check reads.
  local      <workspace>/warehouse/warehouse.db
  bigquery   the live dataset; its companion file is <workspace>/warehouse/bigquery_live.db

THE TEST AREA is where everything that tries something writes: a generation job's test run and
first run, healing's sandbox and control loads, the load of a new column, any proposal's proof.
Each try has its own SCOPE, so two tries never see each other's tables:
  local      one file per scope: <workspace>/warehouse/test/<scope>.db
  bigquery   the test dataset, the scope's tables named <scope>__<table>; its companion file is
             <workspace>/warehouse/test/<scope>.bq.db

Nothing in the test area is read by a scheduled load, a detection check or a page about live data.
``clean`` removes a scope (its tables and its files); ``compare`` states how a table in a scope
differs from the same table in live.
"""
from __future__ import annotations

import re
from pathlib import Path

from . import Storage, open_storage

BACKENDS = ("local", "bigquery")
LIVE, TEST = "live", "test"
PROJECT_RE = re.compile(r"^[a-z][a-z0-9\-]{4,61}[a-z0-9]$")
SCOPE_RE = re.compile(r"[^A-Za-z0-9_]+")


def _slug(name: str) -> str:
    return re.sub(r"[^a-z0-9_]+", "_", str(name).lower()).strip("_") or "workspace"


def config(ws) -> dict:
    """The storage settings with defaults filled in."""
    raw = ws.cfg.get("storage") or {}
    backend = str(raw.get("backend") or "local")
    if backend not in BACKENDS:
        raise ValueError(f"workspace.yaml storage.backend is {backend!r}; it must be one of {', '.join(BACKENDS)}")
    bq = dict(raw.get("bigquery") or {})
    slug = _slug(ws.name)
    bq.setdefault("live_dataset", f"pa_{slug}_live")
    bq.setdefault("test_dataset", f"pa_{slug}_test")
    return {"backend": backend, "bigquery": bq}


def scope_name(scope: str) -> str:
    s = SCOPE_RE.sub("_", str(scope)).strip("_")
    if not s:
        raise ValueError("a test scope needs a name")
    return s[:120]


def _bigquery(ws, bq: dict, area: str, scope: str | None) -> Storage:
    from .bigquery import BigQueryStorage
    if not bq.get("project"):
        raise ValueError("workspace.yaml names no BigQuery project: run `pa storage connect bigquery --project "
                         "<id> --location <location>` first")
    if area == LIVE:
        return BigQueryStorage(bq["project"], bq["live_dataset"], ws.warehouse_dir / "bigquery_live.db",
                               bq.get("location"), "", bq.get("expiry_days"))
    s = scope_name(scope)
    return BigQueryStorage(bq["project"], bq["test_dataset"], ws.warehouse_dir / TEST / f"{s}.bq.db",
                           bq.get("location"), f"{s}__", bq.get("expiry_days"))


def storage(ws, area: str = LIVE, scope: str | None = None, backend: str | None = None) -> Storage:
    """The storage of one area of the workspace (``scope`` names a try in the test area)."""
    cfg = config(ws)
    backend = backend or cfg["backend"]
    if area not in (LIVE, TEST):
        raise ValueError(f"no such area: {area}")
    if area == TEST and not scope:
        raise ValueError("the test area is used one scope at a time")
    if backend == "bigquery":
        return _bigquery(ws, cfg["bigquery"], area, scope)
    if area == LIVE:
        return open_storage(ws.local_warehouse)
    return open_storage(ws.warehouse_dir / TEST / f"{scope_name(scope)}.db")


def live(ws) -> Storage:
    return storage(ws, LIVE)


def test(ws, scope: str) -> Storage:
    return storage(ws, TEST, scope)


def scopes(ws) -> list:
    """The scopes that hold something in the test area (by their files on this machine)."""
    folder = ws.warehouse_dir / TEST
    if not folder.is_dir():
        return []
    out = set()
    for p in folder.iterdir():
        name = p.name
        for suffix in ("-journal", "-wal"):
            if name.endswith(suffix):
                name = name[:-len(suffix)]
        if name.endswith(".bq.db"):
            out.add(name[:-6])
        elif name.endswith(".db"):
            out.add(name[:-3])
    return sorted(out)


def clean(ws, scope: str) -> None:
    """Remove a scope of the test area, on whichever backend holds something for it."""
    s = scope_name(scope)
    folder = ws.warehouse_dir / TEST
    if (folder / f"{s}.bq.db").exists() or config(ws)["backend"] == "bigquery":
        try:
            storage(ws, TEST, s, "bigquery").destroy()
        except ValueError:                                    # no project connected: nothing can be there
            pass
    open_storage(folder / f"{s}.db").destroy()


def clean_all(ws) -> list:
    done = scopes(ws)
    for s in done:
        clean(ws, s)
    return done


# ------------------------------------------------------------------ scratch workspaces
def beside(ws, path, scope: str) -> Storage:
    """The storage a scratch warehouse file stands for under this workspace's backend: the file
    itself (local), or a scope of the workspace's test area whose companion is beside that file."""
    cfg = config(ws)
    if cfg["backend"] == "bigquery":
        from .bigquery import BigQueryStorage
        bq = cfg["bigquery"]
        return BigQueryStorage(bq["project"], bq["test_dataset"], Path(path).with_suffix(".bq.db"),
                               bq.get("location"), f"{scope_name(scope)}__", bq.get("expiry_days"))
    return open_storage(Path(path))


def scratch_settings(ws_cfg: dict, backend: str | None = None) -> dict:
    """The storage block for a scratch copy of a workspace: the same backend (or the one asked
    for) and project, and NO dataset names, so the copy's areas are named after the copy and never
    are the original's."""
    raw = dict(ws_cfg.get("storage") or {})
    out = {"backend": backend or str(raw.get("backend") or "local")}
    bq = {k: v for k, v in (raw.get("bigquery") or {}).items() if k not in ("live_dataset", "test_dataset")}
    if out["backend"] == "bigquery" and not bq.get("project"):
        raise ValueError("the workspace is not connected to a BigQuery project (`pa storage connect bigquery`)")
    if bq:
        out["bigquery"] = bq
    return out


def ensure_areas(ws) -> None:
    """Make the workspace's two areas exist (BigQuery: its datasets; local: nothing to make)."""
    cfg = config(ws)
    if cfg["backend"] == "bigquery":
        live(ws).ensure_dataset()
        storage(ws, TEST, "x").ensure_dataset()


def remove_areas(ws, original) -> list:
    """Remove BOTH areas of a scratch workspace for good (BigQuery: its two datasets with
    everything in them). Refused when an area is one of ``original``'s: a scratch copy is removed,
    the workspace it was copied from never is. Returns what was removed."""
    cfg, own = config(ws), config(original)
    if cfg["backend"] != "bigquery":
        return []
    bq, keep = cfg["bigquery"], {own["bigquery"].get("live_dataset"), own["bigquery"].get("test_dataset")}
    gone = []
    for st, name in ((live(ws), bq["live_dataset"]), (storage(ws, TEST, "x"), bq["test_dataset"])):
        if name in keep:
            raise RuntimeError(f"{name} belongs to the workspace this was copied from: not removed")
        if st.api.dataset() is not None:
            st.api.delete_dataset()
            gone.append(name)
    return gone


# ------------------------------------------------------------------ changing workspace.yaml
def _write_block(ws, block: dict) -> None:
    """Replace the top-level ``storage:`` block of workspace.yaml, leaving every other line as it is."""
    import yaml
    f = ws.root / "workspace.yaml"
    lines = f.read_text().splitlines()
    out, skipping = [], False
    for line in lines:
        if skipping and (line.startswith((" ", "\t")) or not line.strip()):
            continue
        skipping = line.startswith("storage:")
        if not skipping:
            out.append(line)
    while out and not out[-1].strip():
        out.pop()
    text = "\n".join(out) + "\n" + yaml.safe_dump({"storage": block}, sort_keys=False)
    tmp = f.with_suffix(".yaml.tmp")
    tmp.write_text(text)
    tmp.replace(f)


def save(ws, backend: str | None = None, bigquery: dict | None = None):
    """Record the backend and/or the BigQuery settings; returns the workspace as it now reads."""
    from ... import workspace as W
    cfg = config(ws)
    raw = dict(ws.cfg.get("storage") or {})
    block = {"backend": backend or cfg["backend"]}
    bq = {**(raw.get("bigquery") or {}), **(bigquery or {})}
    bq = {k: v for k, v in bq.items() if v is not None}
    if bq:
        block["bigquery"] = bq
    if block["backend"] not in BACKENDS:
        raise ValueError(f"unknown storage: {block['backend']}")
    _write_block(ws, block)
    return W.load(ws.root)


# ------------------------------------------------------------------ a test table beside live
def compare(test_storage: Storage, live_storage: Storage, table: str, ignore=(), key=None) -> dict:
    """How ``table`` in a test scope differs from the same table in live, both read through their
    storage. ``ignore``: columns left out (the load-time column). ``key``: the columns that name a
    row; with one, a row whose key is on both sides with other values counts as changed.

    {"test_rows", "live_rows" (None: not in live), "columns_added", "columns_removed",
     "added", "removed", "changed", "same", "identical", "text"}"""
    from collections import Counter
    t = test_storage.rows(table)
    lv = live_storage.rows(table)
    if t is None:
        return {"test_rows": None, "live_rows": len(lv[1]) if lv else None, "identical": False,
                "text": f"The test load made no table {table}."}
    tcols = [c for c in t[0] if c not in ignore]
    if lv is None:
        return {"test_rows": len(t[1]), "live_rows": None, "columns_added": tcols, "columns_removed": [],
                "added": len(t[1]), "removed": 0, "changed": 0, "same": 0, "identical": False,
                "text": f"In the test area {table} has {len(t[1]):,} row(s) and {len(tcols)} column(s). "
                        "There is no such table in live yet: approving creates it."}
    lcols = [c for c in lv[0] if c not in ignore]
    added_cols = [c for c in tcols if c not in lcols]
    removed_cols = [c for c in lcols if c not in tcols]
    shared = [c for c in tcols if c in lcols]
    ti, li = [t[0].index(c) for c in shared], [lv[0].index(c) for c in shared]
    trows = Counter(tuple(r[i] for i in ti) for r in t[1])
    lrows = Counter(tuple(r[i] for i in li) for r in lv[1])
    only_t, only_l = trows - lrows, lrows - trows
    same = sum((trows & lrows).values())
    changed = 0
    key = [k for k in (key or []) if k in shared]
    if key:
        ki = [shared.index(k) for k in key]
        tk = Counter(tuple(r[i] for i in ki) for r in only_t.elements())
        lk = Counter(tuple(r[i] for i in ki) for r in only_l.elements())
        changed = sum((tk & lk).values())
    added, removed = sum(only_t.values()) - changed, sum(only_l.values()) - changed
    identical = not (added or removed or changed or added_cols or removed_cols)
    bits = [f"In the test area {table} has {len(t[1]):,} row(s); live has {len(lv[1]):,}."]
    if identical:
        bits.append("The two hold exactly the same rows and columns.")
    else:
        if added_cols:
            bits.append(f"Column(s) only in the test table: {', '.join(added_cols)}.")
        if removed_cols:
            bits.append(f"Column(s) only in live: {', '.join(removed_cols)}.")
        over = "Compared on the columns both have: " if (added_cols or removed_cols) else ""
        parts = [f"{added:,} row(s) are in the test table and not in live", f"{removed:,} row(s) are in live and "
                 "not in the test table"]
        if key:
            parts.append(f"{changed:,} row(s) have the same {', '.join(key)} with other values")
        bits.append(over + "; ".join(parts) + f"; {same:,} row(s) are the same.")
        if not key:
            bits.append("No column names a row here, so a changed row counts as one removed and one added.")
    return {"test_rows": len(t[1]), "live_rows": len(lv[1]), "columns_added": added_cols,
            "columns_removed": removed_cols, "added": added, "removed": removed, "changed": changed, "same": same,
            "identical": identical, "text": " ".join(bits)}
