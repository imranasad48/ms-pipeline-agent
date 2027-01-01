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
        raw_live_dataset: pa_<workspace>_raw_live          # the layers of dbt pipelines (docs/dbt.md);
        raw_test_dataset: pa_<workspace>_raw_test          # these four names are the defaults
        cleaned_live_dataset: pa_<workspace>_cleaned_live
        cleaned_test_dataset: pa_<workspace>_cleaned_test

THREE LAYERS, each with a live and a test area: ``raw`` (each source as delivered), ``cleaned`` (one
typed table per source) and ``ready`` (the tables people use, the tables of Python pipelines, and
the run record). ``ready`` is what a workspace always had: its live and test areas are the ones
below. ``raw`` and ``cleaned`` are storages of their own beside it, made when a dbt pipeline first
loads them:
  local      beside the warehouse file: warehouse.raw.db, warehouse.cleaned.db; a test scope: test/<scope>.raw.db, .cleaned.db
  bigquery   the four datasets above; companions bigquery_live.raw.db, bigquery_live.cleaned.db, and
             test/<scope>.raw.bq.db, test/<scope>.cleaned.bq.db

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

from ...dashboard.ui.words import count as _count, counted as _counted

import re
from collections import Counter
from pathlib import Path

from . import Storage, open_storage

BACKENDS = ("local", "bigquery")
LIVE, TEST = "live", "test"
RAW, CLEANED, READY = "raw", "cleaned", "ready"
LAYERS = (RAW, CLEANED, READY)
LAYER_TEXT = {RAW: "each source as it was delivered", CLEANED: "one typed table per source",
              READY: "the tables people use, and the run record"}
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
    warn = raw.get("query_warn_fraction", 0.5)
    try:
        warn = min(1.0, max(0.0, float(warn)))
    except (TypeError, ValueError):
        raise ValueError("workspace.yaml storage.query_warn_fraction must be a number between 0 and 1") from None
    return {"backend": backend, "bigquery": bq, "query_warn_fraction": warn}


def _layer(layer: str | None) -> str:
    layer = layer or READY
    if layer not in LAYERS:
        raise ValueError(f"no such layer: {layer} (layers: {', '.join(LAYERS)})")
    return layer


def dataset_of(bq: dict, area: str, layer: str) -> str:
    """The dataset of a layer's area: the one the settings name, else the ready area's name with
    the layer in it (pa_<workspace>_live -> pa_<workspace>_raw_live)."""
    ready = bq[f"{area}_dataset"]
    if layer == READY:
        return ready
    named = bq.get(f"{layer}_{area}_dataset")
    if named:
        return str(named)
    tail = f"_{area}"
    return f"{ready[:-len(tail)]}_{layer}{tail}" if ready.endswith(tail) else f"{ready}_{layer}"


def scope_name(scope: str) -> str:
    s = SCOPE_RE.sub("_", str(scope)).strip("_")
    if not s:
        raise ValueError("a test scope needs a name")
    return s[:120]


def _bigquery(ws, bq: dict, area: str, scope: str | None, layer: str = READY) -> Storage:
    from .bigquery import BigQueryStorage
    if not bq.get("project"):
        raise ValueError("workspace.yaml names no BigQuery project: run `pa storage connect bigquery --project "
                         "<id> --location <location>` first")
    from . import layer_file
    brief = bool(ws.cfg.get("scratch"))          # a scratch copy (the evaluation makes them): nothing kept
    names = {k: dataset_of(bq, area, k) for k in LAYERS}                 # this area's dataset of each layer,
    names.update({f"build:{k}": dataset_of(bq, TEST, k) for k in LAYERS})  # and where each layer is built
    if area == LIVE:
        return BigQueryStorage(bq["project"], names[layer], layer_file(ws.warehouse_dir / "bigquery_live.db", layer),
                               bq.get("location"), "", bq.get("expiry_days"), names, brief)
    s = scope_name(scope)
    return BigQueryStorage(bq["project"], names[layer], layer_file(ws.warehouse_dir / TEST / f"{s}.bq.db", layer),
                           bq.get("location"), f"{s}__", bq.get("expiry_days"), names, brief)


def storage(ws, area: str = LIVE, scope: str | None = None, backend: str | None = None,
            layer: str | None = None) -> Storage:
    """The storage of one area of one layer of the workspace (``scope`` names a try in the test
    area; ``layer`` defaults to ready, the layer a workspace always had)."""
    cfg = config(ws)
    backend = backend or cfg["backend"]
    layer = _layer(layer)
    if area not in (LIVE, TEST):
        raise ValueError(f"no such area: {area}")
    if area == TEST and not scope:
        raise ValueError("the test area is used one scope at a time")
    if backend == "bigquery":
        return _bigquery(ws, cfg["bigquery"], area, scope, layer)
    from . import layer_file
    if area == LIVE:
        return open_storage(layer_file(ws.local_warehouse, layer))
    return open_storage(layer_file(ws.warehouse_dir / TEST / f"{scope_name(scope)}.db", layer))


def live(ws, layer: str | None = None) -> Storage:
    return storage(ws, LIVE, layer=layer)


def test(ws, scope: str, layer: str | None = None) -> Storage:
    return storage(ws, TEST, scope, layer=layer)


def live_layers(ws, used_only: bool = True) -> dict:
    """{layer: its live storage}; with ``used_only`` only the layers that hold something (ready is
    always one: it holds the run record)."""
    out = {}
    for layer in LAYERS:
        st = live(ws, layer)
        if layer == READY or not used_only or st.exists():
            out[layer] = st
    return out


def sibling(st: Storage, ws, layer: str) -> Storage:
    """The storage of another layer in the same area as ``st`` (the same test scope, or live)."""
    area, scope, _ = locate(ws, st)
    return storage(ws, area, scope, layer=layer)


def locate(ws, st: Storage) -> tuple:
    """(area, scope, layer) of a storage of this workspace, from its record file's name."""
    f = Path(st.record_file)
    for layer in LAYERS:
        if Path(live(ws, layer).record_file).resolve() == f.resolve():
            return LIVE, None, layer
    if f.parent.name != TEST:
        raise ValueError(f"{f.name} is not a storage of this workspace")
    scope, layer = _scope_file(f.name)
    return TEST, scope, layer


def _scope_file(name: str) -> tuple:
    """(scope, layer) a file of the test area belongs to; (None, None) for any other file."""
    for suffix in ("-journal", "-wal", "-shm"):
        if name.endswith(suffix):
            name = name[:-len(suffix)]
    for end in (".bq.db", ".db"):
        if name.endswith(end):
            stem = name[:-len(end)]
            for layer in (RAW, CLEANED):
                if stem.endswith(f".{layer}"):
                    return stem[:-len(layer) - 1], layer
            return (stem, READY) if "." not in stem else (None, None)
    return None, None


def scopes(ws) -> list:
    """The scopes that hold something in the test area (by their files on this machine)."""
    folder = ws.warehouse_dir / TEST
    if not folder.is_dir():
        return []
    out = set()
    for p in folder.iterdir():
        scope, _layer_ = _scope_file(p.name)
        if scope:
            out.add(scope)
    return sorted(out)


def clean(ws, scope: str) -> None:
    """Remove a scope of the test area, on whichever backend holds something for it."""
    s = scope_name(scope)
    folder = ws.warehouse_dir / TEST
    for layer in LAYERS:
        dot = "" if layer == READY else f".{layer}"
        if (folder / f"{s}{dot}.bq.db").exists() or (layer == READY and config(ws)["backend"] == "bigquery"):
            try:
                storage(ws, TEST, s, "bigquery", layer).destroy()
            except ValueError:                                # no project connected: nothing can be there
                pass
        open_storage(folder / f"{s}{dot}.db").destroy()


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
    bq = {k: v for k, v in (raw.get("bigquery") or {}).items() if not k.endswith("_dataset")}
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
    bq = cfg["bigquery"]
    keep = {dataset_of(own["bigquery"], area, layer) for layer in LAYERS for area in (LIVE, TEST)}
    gone = []
    areas = [(storage(ws, area, "x" if area == TEST else None, layer=layer), dataset_of(bq, area, layer))
             for layer in LAYERS for area in (LIVE, TEST)]
    for st, name in areas:
        if name in keep:
            raise RuntimeError(f"{name} belongs to the workspace this was copied from: not removed")
        if st.api.dataset() is not None:
            st.api.delete_dataset()
            gone.append(name)
    return gone


# ------------------------------------------------------------------ another project
# What this machine keeps ABOUT a project's tables: the companion files of the live area (the run
# record, the load state, what each table should hold, the read copies) and what the service last
# found there. None of it is true of another project.
SHELF = "projects"
PROJECT_STATE = ("warehouse_checks.json", "storage_keep.json", "storage_queries.json", "storage_test.json")


def _project_files(ws) -> list:
    out = [p for p in sorted(ws.warehouse_dir.glob("bigquery_live*")) if p.is_file()]
    return out + [ws.state / n for n in PROJECT_STATE if (ws.state / n).is_file()]


def change_project(ws, old: str, new: str) -> dict:
    """The workspace leaves BigQuery project ``old`` for ``new``. What this machine keeps about
    ``old``'s tables is set aside, whole, in <warehouse>/projects/<old>/ (connecting to ``old``
    again brings it back), and what was set aside for ``new`` earlier is brought back. A project
    seen for the first time starts with nothing: no run record, no expectation of any table.
    Returns {"set_aside": n, "brought_back": n, "new": bool}. The caller has made sure nothing is
    using the files (the workspace is on local storage and no try is unfinished)."""
    import shutil
    shelf = ws.warehouse_dir / SHELF
    mine = _project_files(ws)
    if mine:
        dest = shelf / old
        if dest.exists() and any(dest.iterdir()):
            raise ValueError(f"files of project {old} are set aside already in {dest}: they are not overwritten")
        dest.mkdir(parents=True, exist_ok=True)
        for p in mine:
            shutil.move(str(p), str(dest / p.name))
    back = shelf / new
    names = sorted(p for p in back.iterdir() if p.is_file()) if back.is_dir() else []
    for p in names:
        home = ws.state if p.name in PROJECT_STATE else ws.warehouse_dir
        shutil.move(str(p), str(home / p.name))
    if back.is_dir() and not any(back.iterdir()):
        back.rmdir()
    return {"set_aside": len(mine), "brought_back": len(names), "new": not names}


def await_first_loads(ws) -> list:
    """In the BigQuery project the workspace is connected to now, note for every pipeline's table
    that it awaits its first load there (the storage log). Until that load, the table is "not
    loaded yet" on the pages and no check calls it missing. Returns the tables."""
    from . import keep
    from .bigquery import FIRST_LOAD
    live = storage(ws, LIVE, backend="bigquery")
    tables = sorted(keep.destinations(ws.contracts))
    for t in tables:
        live.note(t, FIRST_LOAD, f"the workspace was connected to project {live.project}; the table is loaded there "
                                 "by its pipeline's next run, from the sources")
    return tables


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
    from ... import workspace as W
    W.write_settings(ws.root, text)         # in place: a running Airflow mounts this very file


def save(ws, backend: str | None = None, bigquery: dict | None = None):
    """Record the backend and/or the BigQuery settings; returns the workspace as it now reads."""
    from ... import workspace as W
    cfg = config(ws)
    raw = dict(ws.cfg.get("storage") or {})
    block = {**{k: v for k, v in raw.items() if k not in ("backend", "bigquery")},
             "backend": backend or cfg["backend"]}
    bq = {**(raw.get("bigquery") or {}), **(bigquery or {})}
    bq = {k: v for k, v in bq.items() if v is not None}
    if bq:
        block["bigquery"] = bq
    if block["backend"] not in BACKENDS:
        raise ValueError(f"unknown storage: {block['backend']}")
    _write_block(ws, block)
    return W.load(ws.root)


# ------------------------------------------------------------------ a test table beside live
class Column:
    """What a column of a table holds, seen value by value: its kind, and of numbers the total and the bounds."""

    def __init__(self):
        self.n, self.kinds, self.total, self.low, self.high, self.numbers = 0, set(), 0, None, None, True

    def see(self, v) -> None:
        if v is None:
            return
        self.n += 1
        if len(self.kinds) < 2 and (k := value_kind((v,))):
            self.kinds.add(k)
        if not self.numbers:
            return
        if not isinstance(v, (int, float)) or isinstance(v, bool):
            self.numbers = False
            return
        self.total += v
        self.low = v if self.low is None or v < self.low else self.low
        self.high = v if self.high is None or v > self.high else self.high

    @property
    def kind(self) -> str:
        return "mixed" if len(self.kinds) > 1 else next(iter(self.kinds), "")


def _seen(rows, width: int) -> tuple:
    """(how many rows, [what each column holds])"""
    cols, n = [Column() for _ in range(width)], 0
    for r in rows:
        n += 1
        for c, v in zip(cols, r):
            c.see(v)
    return n, cols


def _figures(cols: list, test: list, live: list, new: list, key: list) -> list:
    return _figures_of(cols, _seen(test, len(cols))[1], _seen(live, len(cols))[1], _outside(new, _seen(live, len(cols))[1]), key)


def _outside(new, live: list, into: list | None = None) -> list:
    """[[new values, of them below what the column held, above it]] per column, added to ``into``."""
    into = into or [[0, 0, 0] for _ in live]
    for r in new:
        for t, c, v in zip(into, live, r):
            if v is None or not c.numbers or c.low is None or not isinstance(v, (int, float)):
                continue
            t[0] += 1
            t[1] += v < c.low
            t[2] += v > c.high
    return into


def _figures_of(cols: list, test: list, live: list, fresh: list, key: list) -> list:
    """The key figures of a table before and after: for every column that holds numbers (and names no row) its
    total, lowest and highest value now and in the test load, and how many of the new rows lie below or above
    everything the table held. A person sees there what a count of rows does not show."""
    return [{"column": c, "total_live": a.total, "total_test": b.total, "min_live": a.low, "max_live": a.high, "min_test": b.low,
             "max_test": b.high, "new_rows": n, "below": lo, "above": hi}
            for c, b, a, (n, lo, hi) in zip(cols, test, live, fresh) if c not in key and a.n and b.n and a.numbers and b.numbers]


def value_kind(values) -> str:
    """What a column holds, from its values: "text", "number", "date", "moment", "yes or no", "mixed", "" when it is
    empty. Whole numbers and numbers with decimals are one kind: no value is lost between them."""
    import datetime as dt
    import numbers
    kinds = set()
    for v in values:
        if v is None or v != v:
            continue
        kinds.add("yes or no" if isinstance(v, bool) else "number" if isinstance(v, numbers.Number) or type(v).__name__ == "Decimal"
                  else "moment" if isinstance(v, dt.datetime) else "date" if isinstance(v, dt.date) else "text")
        if len(kinds) > 1:
            return "mixed"
    return next(iter(kinds), "")


def as_said(v):
    """A value as the text of what it says, whatever type holds it: 12, 12.0 and "12" are one, so are a moment and
    its text. Used where a column changed its type between two builds of a table; "0012" stays another value than 12."""
    import datetime as dt
    import re
    if v is None or v != v:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    s = " ".join(str(v).split()) if not isinstance(v, (dt.datetime, dt.date)) else v.isoformat(*([" "] if isinstance(v, dt.datetime) else []))
    if re.fullmatch(r"-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?", s):
        try:
            n = float(s)
            return str(int(n)) if n.is_integer() and abs(n) < 2 ** 53 else s if "." not in s else repr(n)
        except (ValueError, OverflowError):
            return s
    if re.match(r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d", s):
        s = re.sub(r"\.0+(?=$|[+Z-])", "", s.replace("T", " ", 1))
        s = re.sub(r"(\+00:00|Z| UTC)$", "", s)
    return s.lower() if s.lower() in ("true", "false") else s


def compare(test_storage: Storage, live_storage: Storage, table: str, ignore=(), key=None) -> dict:
    """How ``table`` in a test scope differs from the same table in live, both read through their
    storage. ``ignore``: columns left out (the load-time column). ``key``: the columns that name a
    row; with one, a row whose key is on both sides with other values counts as changed.

    {"test_rows", "live_rows" (None: not in live), "columns_added", "columns_removed",
     "added", "removed", "changed", "same", "identical", "text"}"""
    import numpy as np

    from .samerows import differences, mark

    def look(store):
        """(columns, how many rows, {column: what it holds})"""
        got = store.each(table, lambda cols, rows: (cols, *_seen(rows, len(cols))))
        return got and ([c for c in got[0] if c not in ignore], got[1], dict(zip(got[0], got[2])))
    t, lv = look(test_storage), look(live_storage)
    if t is None:
        return {"test_rows": None, "live_rows": lv[1] if lv else None, "identical": False,
                "text": f"The test load made no table {table}."}
    tcols, n_test, held_t = t
    if lv is None:
        return {"test_rows": n_test, "live_rows": None, "columns_added": tcols, "columns_removed": [],
                "added": n_test, "removed": 0, "changed": 0, "same": 0, "identical": False,
                "text": f"In the test area {table} has {_count(n_test, 'row')} and {len(tcols)} column(s). "
                        "There is no such table in live yet: approving creates it."}
    lcols, n_live, held_l = lv
    added_cols = [c for c in tcols if c not in lcols]
    removed_cols = [c for c in lcols if c not in tcols]
    shared = [c for c in tcols if c in lcols]
    kinds = {c: (held_l[c].kind, held_t[c].kind) for c in shared}
    retyped = [{"column": c, "was": a, "now": b} for c, (a, b) in kinds.items() if a and b and a != b]
    other = {shared.index(x["column"]) for x in retyped}      # another type: held against each other as what they say

    def side(store):
        """The rows on the columns both have, given to a function as they are read."""
        def with_rows(fn):
            def shown(cols, rows):
                at = [cols.index(c) for c in shared]
                return fn(tuple(as_said(r[i]) if n in other else r[i] for n, i in enumerate(at)) for r in rows)
            return store.each(table, shown)
        return with_rows
    test, live = side(test_storage), side(live_storage)

    def marks(rows):
        cols = [[] for _ in other]
        for r in rows:
            for c, n in zip(cols, sorted(other)):
                c.append(mark((r[n],)))
        return [np.sort(np.array(c, dtype="<i8")) for c in cols]
    if other:
        for x, a, b in zip(sorted(retyped, key=lambda x: shared.index(x["column"])), test(marks), live(marks)):
            x["same_values"] = bool(np.array_equal(a, b))
    key = [k for k in (key or []) if k in shared]
    ki, named, fresh = [shared.index(k) for k in key], ([], []), [[0, 0, 0] for _ in shared]
    was = [held_l[c] for c in shared]

    apart_rows = ({}, {})                     # by key, as long as there are not too many to hold

    def apart(only_t, only_l):
        _outside(only_t, was, fresh)
        for into, rows in zip(apart_rows, (only_t, only_l)):
            if key and len(into) <= HELD_APART:
                into.update({tuple(r[i] for i in ki): r for r in rows})
        for into, rows in zip(named, (only_t, only_l)):
            into += [mark(tuple(r[i] for i in ki)) for r in rows] if key else []
    diff = differences(test, live, apart)
    changed = sum((Counter(named[0]) & Counter(named[1])).values()) if key else 0
    added, removed, same = diff["only_a"] - changed, diff["only_b"] - changed, n_test - diff["only_a"]
    identical = not (added or removed or changed or added_cols or removed_cols or retyped)
    figures = _figures_of(shared, [held_t[c] for c in shared], was, fresh, key)
    bits = [f"In the test area {table} has {_count(n_test, 'row')}; live has {n_live:,}."]
    if identical:
        bits.append("The two hold exactly the same rows and columns.")
    else:
        if added_cols:
            bits.append(f"Column(s) only in the test table: {', '.join(added_cols)}.")
        if removed_cols:
            bits.append(f"Column(s) only in live: {', '.join(removed_cols)}.")
        if retyped:
            bits.append("Column(s) that hold something else: "
                        + ", ".join(f"{x['column']} ({x['was']} in live, {x['now']} in the test table"
                                    + (", with the same values)" if x["same_values"] else ")") for x in retyped) + ".")
        over = "Compared on the columns both have: " if (added_cols or removed_cols) else ""
        parts = [f"{_counted(added, 'row', 'is', 'are')} in the test table and not in live", f"{_counted(removed, 'row', 'is', 'are')} in live and "
                 "not in the test table"]
        if key:
            parts.append(f"{_counted(changed, 'row', 'has', 'have')} the same {', '.join(key)} with other values")
        bits.append(over + "; ".join(parts) + f"; {_counted(same, 'row', 'is', 'are')} the same.")
        if not key:
            bits.append("No column names a row here, so a changed row counts as one removed and one added.")
    return {"test_rows": n_test, "live_rows": n_live, "columns_added": added_cols,
            "columns_removed": removed_cols, "columns_retyped": retyped, "added": added, "removed": removed, "changed": changed, "same": same,
            "columns_empty": [c for c in added_cols if n_test and not held_t[c].n],
            "identical": identical, "text": " ".join(bits), "figures": figures, "key": key,
            "cells": _cells(shared, *apart_rows) if key and max(map(len, apart_rows)) <= HELD_APART else None}


HELD_APART = 200_000              # rows that differ, held in memory to say which of their cells do (some 100 MB at most)


def _cells(cols: list, test: dict, live: dict) -> dict:
    """{column: in how many rows that both have its value differs}."""
    n = Counter()
    for k in test.keys() & live.keys():
        n.update(c for c, a, b in zip(cols, test[k], live[k]) if a != b and not _nearly(a, b))
    return dict(n)


def _nearly(a, b) -> bool:
    """The same number but for a rounding at the last places."""
    return isinstance(a, float) and isinstance(b, (int, float)) and abs(a - b) <= 1e-9 * max(abs(a), abs(b))
