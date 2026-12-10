#!/usr/bin/env python3
"""One-off, deterministic converter: v1 manifests + the old shared detection settings -> v2 contracts.

    convert_contracts_v2.py --contracts DIR --old-config FILE --old-overlay FILE --data-root DIR --out DIR

--old-config   the package defaults the v1 detector used (git show 9219fbf:pipeline_agent/detection/config.yaml)
--old-overlay  the workspace's dataset-specific settings (detection.yaml)
--data-root    read only to see what the v1 JSON reader picked in each document (one sample file per
               JSON source: the records key, and which envelope keys exist), and to resolve nothing else

Every v2 field is derived from what the v1 detector actually did, so detection behaves the same:

  schedule      v1 chose the cadence by the first folder of path_pattern (default daily, due after 24h)
                and replaced the one '*' by an ISO token: daily YYYY-MM-DD, hourly YYYY-MM-DDTHH, weekly
                YYYY-Www due on the folder's weekday (default Friday). A pattern without '*' was static.
                lateness_tolerance_hours = the v1 global freshness.late_tolerance_hours.
  reader        json: records_path = the key v1 read ("events" if present, else the first list);
                record_count/generated_at/window_start/window_end paths = those envelope keys, when
                present in the sample. sqlite: path#table -> reader.table. xlsx: sheet and header row
                parsed from observed.layout exactly as v1 did.
  unique        v1 manifest._unique_keys, merged across contracts sharing the source.
  critical_columns  v1 key_columns from the shared config, else the columns of the contract's
                `unique` checks.
  ranges        every numeric column (v1 learned an envelope for all of them) with learn: true;
                v1 `range` checks become declared bounds (min_exclusive stays exclusive); a
                value_range override with min and max replaces the learned envelope (learn: false).
  closed_sets, ordering, series, formats, null_tolerance   from the shared config's
                known_values, out_of_order.time_columns, iot_behavior, formats, nulls.overrides.
  references    v1 parsed "<folder>.<column>": every source in that folder with that column; the
                parent side is the union. Other forms v1 silently ignored are resolved here by
                matching each qualifier against a source id, folder, file stem or sqlite table
                (exactly one candidate required) and reported.
  destination.load_time_column = loaded_at (the column v1 run_health always looked for).

Forms the converter cannot resolve stop it with an error. Everything not mechanical is printed.
"""
from __future__ import annotations

import argparse
import copy
import json
import re
import sys
from pathlib import Path

import yaml

NUMERIC = ("int64", "float64")
TOKENS = {"daily": "{YYYY}-{MM}-{DD}", "hourly": "{YYYY}-{MM}-{DD}T{HH}", "weekly": "{GGGG}-W{WW}"}
NOTES: list = []


def note(msg: str) -> None:
    NOTES.append(msg)


def merge(base: dict, over: dict) -> dict:
    out = copy.deepcopy(base)
    for k, v in (over or {}).items():
        out[k] = merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else copy.deepcopy(v)
    return out


def rel_pattern(pat: str) -> str:
    return pat.replace("${DATA_ROOT}", "").lstrip("/")


def folder(pat: str) -> str:
    return rel_pattern(pat).split("#", 1)[0].split("/", 1)[0]


# ------------------------------------------------------------------ v1 semantics (verbatim logic)
def v1_unique_keys(s: dict, m: dict) -> list:
    schema = s.get("expected_schema", {})
    single = len(m.get("sources", [])) == 1
    keys = []
    for chk in m.get("validation_checks", []):
        if chk.get("type") != "unique":
            continue
        params = chk.get("params", {})
        if params.get("source", s["id"] if single else None) != s["id"]:
            continue
        cols = tuple(c for c in (params.get("columns") or params.get("key") or ()) if c in schema)
        if cols and cols not in keys:
            keys.append(cols)
    return keys


def v1_key_columns(s: dict, m: dict, cfg: dict) -> list:
    if s["id"] in cfg.get("key_columns", {}):
        return list(cfg["key_columns"][s["id"]])
    schema = s.get("expected_schema", {})
    cols = []
    for chk in m.get("validation_checks", []):
        if chk.get("type") == "unique":
            cols += [c for c in chk.get("params", {}).get("columns", []) if c in schema and c not in cols]
    return sorted(cols)


def declared_ranges(s: dict, m: dict) -> dict:
    """`range` checks of this source -> {col: {min|min_exclusive, max|max_exclusive}} (both v1 forms
    plus the per-column mapping form v1 did not understand, reported)."""
    schema = s.get("expected_schema", {})
    single = len(m.get("sources", [])) == 1
    out: dict = {}
    for chk in m.get("validation_checks", []):
        if chk.get("type") != "range":
            continue
        params = chk.get("params", {})
        if params.get("source", s["id"] if single else None) != s["id"]:
            continue
        cols = params.get("columns") or [params.get("column")]
        if isinstance(cols, dict):
            note(f"{m['pipeline_id']}/{s['id']}: range check {chk.get('id')!r} names its columns as a "
                 f"mapping {cols}; v1 read no bound from it (silently ignored). Converted as declared.")
            per = {c: b for c, b in cols.items()}
        else:
            b = {k: params[k] for k in ("min", "max", "min_exclusive", "max_exclusive") if k in params}
            per = {c: b for c in cols}
        for c, b in per.items():
            if c in schema and b:
                out.setdefault(c, {}).update({k: v for k, v in b.items()
                                              if k in ("min", "max", "min_exclusive", "max_exclusive")})
    return out


# ------------------------------------------------------------------ helpers for v2 fields
def json_reader(sample: Path, declared: str | None, sid: str) -> dict:
    doc = json.loads(sample.read_text())
    rd: dict = {}
    if isinstance(doc, dict):
        key = "events" if "events" in doc else next((k for k, v in doc.items() if isinstance(v, list)), None)
        if key is None:
            sys.exit(f"{sid}: {sample} has no records list")
        rd["records_path"] = key
        if declared and declared != key:
            note(f"{sid}: v1 manifest declared records_path {declared!r} but the v1 reader used {key!r}; kept {key!r}")
        for k in ("record_count", "generated_at"):
            if k in doc:
                rd[f"{k}_path"] = k
        if "window_start" in doc and "window_end" in doc:
            rd["window_start_path"], rd["window_end_path"] = "window_start", "window_end"
    return rd


def xlsx_reader(s: dict) -> dict:
    layout = (s.get("observed") or {}).get("layout", "")
    rd = {}
    m = re.search(r"sheet '([^']+)'", layout)
    if m:
        rd["sheet"] = m.group(1)
    m = re.search(r"header on row (\d+)", layout)
    if m:
        rd["header_row"] = int(m.group(1))
    return rd


def sample_file(data_root: Path, pat: str) -> Path:
    rel = rel_pattern(pat)
    hits = sorted(data_root.glob(rel))
    if not hits:
        sys.exit(f"no file under {data_root} matches {rel}")
    return hits[0]


def build_source(s: dict, m: dict, cfg: dict, data_root: Path, uniques: dict, ranges: dict) -> dict:
    sid, fmt, pat = s["id"], s["format"], s["path_pattern"]
    sub = folder(pat)
    cad = cfg["cadence"].get(sub, {"kind": "daily", "available_after_hours": 24})
    path, table = (pat.split("#", 1) + [None])[:2]
    kind = "static" if "*" not in path or cad["kind"] == "static" else cad["kind"]
    if sub not in cfg["cadence"] and kind != "static":
        note(f"{sid}: folder {sub!r} had no cadence entry; v1 defaulted it to daily/24h (kept)")
    out: dict = {"id": sid, "format": fmt,
                 "path_pattern": path.replace("*", TOKENS[kind]) if kind != "static" else path}
    rd: dict = {}
    if fmt == "sqlite":
        rd["table"] = table
    elif fmt == "json":
        rd = json_reader(sample_file(data_root, pat), s.get("records_path"), sid)
    elif fmt == "xlsx":
        rd = xlsx_reader(s)
    if rd:
        out["reader"] = rd
    sch: dict = {"cadence": kind, "period": "none" if kind == "static" else "filename"}
    if kind == "weekly":
        sch["weekday"] = int(cad.get("weekday", 4))
    if kind != "static":
        sch["available_after_hours"] = cad.get("available_after_hours", 0)
        sch["lateness_tolerance_hours"] = cfg["freshness"]["late_tolerance_hours"]
    out["schedule"] = sch
    if s.get("delivery", "incremental") != "incremental":
        out["delivery"] = s["delivery"]
        out["max_unchanged_periods"] = s["max_unchanged_periods"]
    schema = dict(s["expected_schema"])
    out["expected_schema"] = schema
    if cfg.get("formats", {}).get(sid):
        out["formats"] = dict(cfg["formats"][sid])
    if uniques.get(sid):
        out["unique"] = [list(k) for k in uniques[sid]]
    crit = v1_key_columns(s, m, cfg)
    if crit:
        out["critical_columns"] = crit
    if cfg["nulls"].get("overrides", {}).get(sid):
        out["null_tolerance"] = dict(cfg["nulls"]["overrides"][sid])
    rg: dict = {}
    override = cfg["value_range"].get("overrides", {}).get(sid, {})
    for col, t in schema.items():
        if t not in NUMERIC:
            continue
        ov, dec = override.get(col, {}), ranges.get(sid, {}).get(col, {})
        entry = {"learn": not ("min" in ov and "max" in ov)}
        lo = [(ov["min"], "min")] if "min" in ov else []
        hi = [(ov["max"], "max")] if "max" in ov else []
        lo += [(dec[k], k) for k in ("min", "min_exclusive") if k in dec]
        hi += [(dec[k], k) for k in ("max", "max_exclusive") if k in dec]
        if lo:                       # v1: an override replaced, a declared bound intersected
            v, k = max(lo, key=lambda x: (x[0], x[1] == "min_exclusive"))
            entry[k] = v
        if hi:
            v, k = min(hi, key=lambda x: (x[0], x[1] != "max_exclusive"))
            entry[k] = v
        rg[col] = entry
    if rg:
        out["ranges"] = rg
    if cfg["referential"].get("known_values", {}).get(sid):
        out["closed_sets"] = list(cfg["referential"]["known_values"][sid])
    tc = cfg["out_of_order"].get("time_columns", {}).get(sid)
    if tc:
        out["ordering"] = {"time_column": tc, "within_period": True, "sorted": True}
    io = cfg.get("iot_behavior", {}).get("sources", {}).get(sid)
    if io:
        flat = cfg["iot_behavior"].get("flatline", {}).get("column")
        out["series"] = {"entity_column": io["device_column"], "time_column": io["time_column"],
                         "value_columns": [flat] if flat in schema else []}
    if s.get("observed"):
        out["observed"] = s["observed"]
    return out


# ------------------------------------------------------------------ references
def resolve_ref(ref: str, key: str | None, all_sources: dict, by_folder: dict, where: str) -> list:
    """[(source_id, column)] a v1 reference string denotes."""
    if key is not None:                       # {child: <id>, parent: <id>, key: <column>}
        if ref in all_sources and key in all_sources[ref]["expected_schema"]:
            note(f"{where}: {ref!r} with key {key!r} (v1 parsed it as folder {ref!r}, column '' and "
                 f"silently ignored it) -> {ref}.{key}")
            return [(ref, key)]
        sys.exit(f"{where}: cannot resolve {ref!r} key {key!r}")
    d, _, col = ref.partition(".")
    if d in by_folder and "." not in col:     # the v1 form: folder.column
        hits = [(s["id"], col) for s in by_folder[d] if col in s["expected_schema"]]
        if not hits:
            note(f"{where}: {ref!r} matched no source in v1 either (dropped)")
        return hits
    parts = ref.split(".")
    col, quals = parts[-1], parts[:-1]

    def names(s):
        pat = rel_pattern(s["path_pattern"])
        path, _, table = pat.partition("#")
        return {s["id"], path.split("/", 1)[0], Path(path).stem, table} - {""}
    cands = [s["id"] for s in all_sources.values()
             if col in s["expected_schema"] and all(q in names(s) for q in quals)]
    if len(cands) != 1:
        sys.exit(f"{where}: cannot resolve {ref!r} (candidates: {cands})")
    note(f"{where}: {ref!r} (v1 read folder {parts[0]!r}, column {'.'.join(parts[1:])!r} and silently "
         f"ignored it) -> {cands[0]}.{col}")
    return [(cands[0], col)]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--contracts", type=Path, required=True)
    ap.add_argument("--old-config", type=Path, required=True)
    ap.add_argument("--old-overlay", type=Path, required=True)
    ap.add_argument("--data-root", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    cfg = merge(yaml.safe_load(a.old_config.read_text()), yaml.safe_load(a.old_overlay.read_text()) or {})
    files = sorted(a.contracts.glob("*.yaml"))
    mans = {p.name: yaml.safe_load(p.read_text()) for p in files}
    all_sources: dict = {}
    by_folder: dict = {}
    uniques: dict = {}
    ranges: dict = {}
    for name, m in mans.items():
        for s in m["sources"]:
            all_sources.setdefault(s["id"], s)
            group = by_folder.setdefault(folder(s["path_pattern"]), [])
            if s["id"] not in [x["id"] for x in group]:
                group.append(s)
            ks = uniques.setdefault(s["id"], [])
            ks += [k for k in v1_unique_keys(s, m) if k not in ks]
            for c, b in declared_ranges(s, m).items():
                ranges.setdefault(s["id"], {}).setdefault(c, {}).update(b)
    # references: manifest-declared, then the shared config's extras (into every contract holding the child)
    refs: dict = {name: [] for name in mans}
    for name, m in mans.items():
        for chk in m.get("validation_checks", []):
            if chk.get("type") != "referential_integrity":
                continue
            p = chk.get("params", {})
            where = f"{name}: {chk.get('id')}"
            child = resolve_ref(p["child"], p.get("key"), all_sources, by_folder, where)
            parent = resolve_ref(p["parent"], p.get("key"), all_sources, by_folder, where)
            for c in child:
                refs[name].append({"child": c, "parent": parent, "description": chk.get("description")})
    for e in cfg["referential"].get("extra", []):
        child = resolve_ref(e["child"], None, all_sources, by_folder, "shared config referential.extra")
        parent = resolve_ref(e["parent"], None, all_sources, by_folder, "shared config referential.extra")
        for c in child:
            for name, m in mans.items():
                if any(s["id"] == c[0] for s in m["sources"]):
                    refs[name].append({"child": c, "parent": parent,
                                       "description": f"moved from the shared detection config "
                                                      f"({e['child']} -> {e['parent']})"})
    a.out.mkdir(parents=True, exist_ok=True)
    defs: dict = {}
    for name, m in mans.items():
        sources = [build_source(s, m, cfg, a.data_root, uniques, ranges) for s in m["sources"]]
        for s in sources:
            cmp = {k: v for k, v in s.items() if k != "observed"}
            if s["id"] in defs and defs[s["id"]][1] != cmp:
                diff = sorted(k for k in set(cmp) | set(defs[s['id']][1]) if cmp.get(k) != defs[s['id']][1].get(k))
                sys.exit(f"{name}: source {s['id']} converts differently than in {defs[s['id']][0]}: {diff}")
            defs.setdefault(s["id"], (name, cmp))
        seen, rlist = set(), []
        for r in refs[name]:
            k = (r["child"], tuple(r["parent"]))
            if k in seen:
                continue
            seen.add(k)
            item = {"child": {"source": r["child"][0], "column": r["child"][1]},
                    "parent": [{"source": s, "column": c} for s, c in r["parent"]]}
            if r.get("description"):
                item["description"] = r["description"]
            rlist.append(item)
        out: dict = {"contract_version": 2}
        for k in ("pipeline_id", "brief", "created", "version"):
            if k in m:
                out[k] = m[k]
        out["sources"] = sources
        if rlist:
            out["references"] = rlist
        for k in ("steps",):
            if k in m:
                out[k] = m[k]
        checks = [c for c in m.get("validation_checks", []) if c.get("type") != "referential_integrity"]
        if checks:
            out["validation_checks"] = checks
        dest = {k: v for k, v in m["destination"].items() if k not in ("type", "path")}   # storage-neutral
        dest["load_time_column"] = "loaded_at"
        out["destination"] = dest
        if "build" in m:
            out["build"] = m["build"]
        (a.out / name).write_text(
            f"# Contract v2 (docs/contract.md). Converted from v1 by tools/convert_contracts_v2.py.\n"
            + yaml.safe_dump(out, sort_keys=False, allow_unicode=True, width=110))
    print(f"converted {len(mans)} contract(s) -> {a.out}")
    for n in NOTES:
        print(f"NOTE {n}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
