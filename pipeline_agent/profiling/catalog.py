"""Source catalog: every source under the data root, and which contracts use it.

Used by the dashboard's "New pipeline" form, `pa profile` and the generation job (one code path).

A source is either a *file group* (files in one folder whose names differ only by a date/week
part, keyed with ``*`` in its place, e.g. ``sales/orders_*.csv``) or a *SQLite table*
(``store/app.db#items``). Catalog keys are the only thing a generation request may name, so no free
path ever reaches the job runner. The date part is found by the same code contracts use
(contracts/periods.py: ISO dates, YYYYMMDD, ISO weeks, date+hour); each group also carries the
v2 ``path_pattern`` that names it and the cadence its granularity suggests.

Files matching the workspace's ``restricted_files`` patterns (the evaluation ground truth) are
dropped by name before anything else looks at them: never opened, never counted, never shown.
"""
from __future__ import annotations

import fnmatch
import re
import sqlite3
from pathlib import Path

import yaml

from ..contracts import shared as SH

from ..contracts import periods as P
from ..workspace import is_restricted

SQLITE_EXT = {".db", ".sqlite", ".sqlite3"}


def withheld(name: str, restricted=()) -> bool:
    return name.startswith(".") or is_restricted(name, restricted)


def _files(root: Path, restricted=()):
    """Relative file paths under root, skipping withheld names and hidden dirs (no symlink escape)."""
    root = root.resolve()
    if not root.is_dir():
        return
    stack = [root]
    while stack:
        d = stack.pop()
        try:
            entries = sorted(d.iterdir())
        except OSError:
            continue
        for p in entries:
            if withheld(p.name, restricted) or p.is_symlink():
                continue
            if p.is_dir():
                stack.append(p)
            elif p.is_file():
                yield p.relative_to(root).as_posix()


def _sqlite_tables(path: Path) -> list[tuple[str, int]]:
    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            names = [r[0] for r in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
            return [(n, len(con.execute(f'PRAGMA table_info("{n}")').fetchall())) for n in names]
        finally:
            con.close()
    except sqlite3.Error:
        return []


def manifest_patterns(manifests_dir: Path) -> list[tuple[str, str]]:
    """[(pipeline_id, data-root-relative path_pattern)] from every contract's sources; a SQLite
    source's pattern is ``<file>#<reader.table>``."""
    out = []
    for p in sorted(Path(manifests_dir).glob("*.yaml")):
        try:
            m = SH.load(p)
        except (OSError, yaml.YAMLError):
            continue
        if not isinstance(m, dict):
            continue
        for s in m.get("sources") or []:
            if not isinstance(s, dict):
                continue
            pat = str(s.get("path_pattern") or "")
            pat = re.sub(r"^\$\{?DATA_ROOT\}?/?", "", pat)
            table = (s.get("reader") or {}).get("table") if isinstance(s.get("reader"), dict) else None
            if pat and table and "#" not in pat:
                pat = f"{pat}#{table}"
            if pat:
                out.append((m.get("pipeline_id", p.stem), pat))
    return out


def build_catalog(data_root: Path, manifests_dir: Path, restricted=()) -> list[dict]:
    """Every source, uncovered first, then by key."""
    root = Path(data_root)
    groups: dict[str, dict] = {}
    tables = []
    for rel in _files(root, restricted):
        folder, name = rel.rsplit("/", 1) if "/" in rel else ("", rel)
        if Path(name).suffix.lower() in SQLITE_EXT:
            for t, ncols in _sqlite_tables(root / rel):
                tables.append({"key": f"{rel}#{t}", "kind": "table", "folder": folder, "name": t,
                               "file": rel, "columns": ncols, "files": [rel]})
            continue
        tokenised, granularity, text = P.infer_pattern(name)
        pattern = name.replace(text, "*", 1) if text else name
        key = f"{folder}/{pattern}" if folder else pattern
        if not text and folder:                       # the date may be in the folders: 2027/03/01/file, 2027-03-01/file
            ftok, granularity, text = dated_folder(folder)
            if text:
                head, tail = folder.split(text, 1)
                folder, pattern = head.rstrip("/"), f"*{tail}/{name}"
                key = f"{head}{pattern}"
                tokenised = f"{ftok[len(head):]}/{name}"
        g = groups.setdefault(key, {"key": key, "kind": "files", "folder": folder, "name": pattern,
                                    "path_pattern": "${DATA_ROOT}/" + (f"{folder}/{tokenised}" if folder
                                                                        else tokenised),
                                    "cadence_hint": P.GRANULARITY_CADENCE[granularity],
                                    "files": [], "dates": []})
        g["files"].append(rel)
        g["dates"] += [text] if text else []
    out = []
    for g in groups.values():
        d = sorted(g.pop("dates"))
        g["count"] = len(g["files"])
        g["date_range"] = (d[0], d[-1]) if d else None
        out.append(g)
    out += tables
    pats = [(pid, pat, _matcher(pat)) for pid, pat in manifest_patterns(manifests_dir)]
    for s in out:
        s["covered_by"] = sorted({pid for pid, pat, match in pats
                                  if pat == s["key"] or any(match(f) for f in s["files"])
                                  or ("#" in pat and match(s["key"]))})
        s["suggest"] = suggest_id(s)
    out.sort(key=lambda s: (bool(s["covered_by"]), s["key"]))
    return out


_NESTED = re.compile(r"(?:^|(?<=/))(\d{4})/(\d{2})/(\d{2})(?:/(\d{2}))?(?=/|$)")


def dated_folder(folder: str) -> tuple[str, str | None, str | None]:
    """(tokenised folder, granularity, the matched text) for a folder path that carries the period:
    as nested folders (2027/03/01, with an hour folder below or not) or in one folder's name."""
    import datetime as dt
    for m in _NESTED.finditer(folder):
        y, mo, d, h = m.groups()
        try:
            dt.date(int(y), int(mo), int(d))
        except ValueError:
            continue
        if not 1990 <= int(y) <= 2100 or (h is not None and int(h) > 23):
            continue
        tok = "{YYYY}/{MM}/{DD}" + ("/{HH}" if h is not None else "")
        return folder[:m.start()] + tok + folder[m.end():], "hour" if h is not None else "day", m.group(0)
    return P.infer_pattern(folder)


def _matcher(pat: str):
    """A contract pattern as a predicate on data-root-relative paths: v2 date tokens through
    contracts/periods.py; a glob ('*') for anything older."""
    if P.tokens_of(pat):
        try:
            rx = P.compile_pattern(pat.split("#", 1)[0])
        except P.PatternError:
            return lambda rel: False
        return lambda rel: bool(rx.fullmatch(rel.split("#", 1)[0]))
    return lambda rel: fnmatch.fnmatchcase(rel, pat)


def suggest_id(s: dict) -> str:
    base = s["name"] if s["kind"] == "table" else re.sub(r"\.[^.]*$", "", s["name"])
    base = re.sub(r"[^a-z0-9]+", "_", base.lower().replace("*", "")).strip("_")
    if s["kind"] == "table" and s["folder"]:
        base = f"{re.sub(r'[^a-z0-9]+', '_', s['folder'].lower()).strip('_')}_{base}"
    if not base or not base[0].isalpha():
        base = "p_" + base
    return base[:48]
