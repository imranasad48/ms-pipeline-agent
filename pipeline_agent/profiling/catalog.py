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
            table = (s.get("reader") or {}).get("table") if isinstance(s.get("reader"), dict) else None
            for pat in SH.patterns(s):
                pat = re.sub(r"^\$\{?DATA_ROOT\}?/?", "", pat)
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
    late: dict[tuple, list] = {}
    two: dict[tuple, list] = {}                       # a year and two digits: a month, or a season over two years (2010-11)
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
        path = f"{folder}/{tokenised}" if folder else tokenised
        if not text and folder:                       # the date may be in the folders: 2027/03/01/file, 2027-03-01/file
            ftok, granularity, text = dated_folder(folder)
            if text:
                head, tail = folder.split(text, 1)
                folder, pattern = head.rstrip("/"), f"*{tail}/{name}"
                key = f"{head}{pattern}"
                path = f"{ftok}/{name}"
        if not text and (y := P.year_last(name)):      # 31-12-2027 or 12-31-2027: the whole set decides, below
            a, z, d1, sep, d2, year = y
            late.setdefault((folder, name[:a], sep, name[z:]), []).append((rel, (d1, d2, year)))
            continue
        if not text and (m := _TWO.search(name)):
            two.setdefault((folder, name[:m.start()], m[0][4:-2], name[m.end():]), []).append((rel, m[0]))
            if not 1 <= int(m[0][-2:]) <= 12:
                groups[rel] = _by_itself(rel, folder, name)
                continue
        if not text:                                  # no day anywhere: a month, a quarter or a year, the finer of name and folder
            tokenised, granularity, text = P.coarse(name)
            ftok, fgran, ftext = coarse_folder(folder)
            if ftext and (not text or P.FINEST.index(fgran) < P.FINEST.index(granularity)):
                at = folder.rindex(ftext)
                head, tail, text, granularity = folder[:at], folder[at + len(ftext):], ftext, fgran
                folder, pattern = head.rstrip("/"), f"*{tail}/{name}"
                key, path = f"{head}{pattern}", f"{ftok}/{name}"
            elif text:
                at = name.rindex(text)
                pattern = name[:at] + "*" + name[at + len(text):]
                key = f"{folder}/{pattern}" if folder else pattern
                path = f"{folder}/{tokenised}" if folder else tokenised
            if text:
                text = P.span_label(P.parse(path, rel).day, granularity)
        g = groups.setdefault(key, {"key": key, "kind": "files", "folder": folder, "name": pattern,
                                    "path_pattern": "${DATA_ROOT}/" + path,
                                    "cadence_hint": P.GRANULARITY_CADENCE[granularity],
                                    "files": [], "dates": []})
        g["files"].append(rel)
        g["dates"] += [text] if text else []
    for (folder, head, sep, tail), found in two.items():      # every name of this shape says together which of the two it is
        if P.seasons(t for _, t in found) or len({(t[:4], t[-2:]) for _, t in found if not 1 <= int(t[-2:]) <= 12}):
            for rel, _ in found:
                for k in [k for k, g in groups.items() if rel in g["files"]]:
                    groups.pop(k)
            for rel, _ in found:
                groups[rel] = _by_itself(rel, folder, rel.rsplit("/", 1)[-1])
    for (folder, head, sep, tail), found in late.items():
        first, why = P.order_of(p for _, p in found)
        if first is None:                             # each file by itself, with the reason (setup/survey.py says it)
            for rel, _ in found:
                name = rel.rsplit("/", 1)[-1]
                groups[rel] = {**_by_itself(rel, folder, name), "no_date": why}
            continue
        tok = sep.join(("{DD}", "{MM}", "{YYYY}") if first == "day" else ("{MM}", "{DD}", "{YYYY}"))
        pre = f"{folder}/" if folder else ""
        groups[f"{pre}{head}*{tail}"] = {
            "key": f"{pre}{head}*{tail}", "kind": "files", "folder": folder, "name": f"{head}*{tail}",
            "path_pattern": "${DATA_ROOT}/" + f"{pre}{head}{tok}{tail}", "cadence_hint": "daily", "files": [r for r, _ in found],
            "dates": [f"{y:04d}-{b:02d}-{a:02d}" if first == "day" else f"{y:04d}-{a:02d}-{b:02d}" for _, (a, b, y) in found]}
    out = []
    for g in groups.values():
        d = sorted(g.pop("dates"))
        if g["cadence_hint"] == "daily" and _weekly(d):
            g["cadence_hint"] = "weekly"
        g["count"] = len(g["files"])
        g["date_range"] = (d[0], d[-1]) if d else None
        out.append(g)
    out = _joined(out, root, [pat for _, pat in manifest_patterns(manifests_dir)])
    out += tables
    pats = [(pid, pat, _matcher(pat)) for pid, pat in manifest_patterns(manifests_dir)]
    for s in out:
        s["covered_by"] = sorted({pid for pid, pat, match in pats
                                  if pat == s["key"] or any(match(f) for f in s["files"])
                                  or ("#" in pat and match(s["key"]))})
        s["suggest"] = suggest_id(s)
        for m in s.get("members") or []:
            m["covered_by"], m["suggest"] = s["covered_by"], suggest_id(m)
    out.sort(key=lambda s: (bool(s["covered_by"]), s["key"]))
    return out


_TWO = re.compile(r"(?<!\d)(?:19|20)\d{2}[-_. ]?\d{2}(?!\d|[-_.]\d)")


def _by_itself(rel: str, folder: str, name: str) -> dict:
    return {"key": rel, "kind": "files", "folder": folder, "name": name, "path_pattern": "${DATA_ROOT}/" + rel,
            "cadence_hint": "static", "files": [rel], "dates": []}


# ------------------------------------------------------------------ folders with the same layout are one source
PART_NAMES = ("folder", "folder_name", "in_folder")


def _header(path: Path) -> tuple | None:
    """The columns of a text file as its first line names them (None: this cannot be told from one line)."""
    import csv
    import json
    try:
        with open(path, "rb") as f:
            first = f.readline(200_000).decode("utf-8-sig", "replace").rstrip("\r\n")
    except OSError:
        return None
    ext = path.suffix.lower()
    if ext in (".jsonl", ".ndjson"):
        try:
            rec = json.loads(first)
        except ValueError:
            return None
        return tuple(sorted(rec)) if isinstance(rec, dict) else None
    if ext not in (".csv", ".tsv", ".txt") or not first.strip():
        return None
    sep = max(",;\t|", key=first.count)
    names = tuple(next(csv.reader([first], delimiter=sep)))
    return names if len(names) > 1 and not any(re.fullmatch(r"[+-]?[\d.,:/ -]+", n.strip()) for n in names if n.strip()) else None


def _as_part(pattern: str, i: int, part: str) -> tuple[str, str] | None:
    """(the pattern with the text of its i-th folder as ``{part}``, wherever the file's name repeats it too; the text)."""
    segs = P.relative(pattern).split("/")
    text = segs[i]
    if P.ANY_RE.search(text):
        return None
    again = re.compile(r"(?<![A-Za-z0-9])" + re.escape(text) + r"(?![A-Za-z0-9])")
    segs = [f"{{{part}}}" if j == i else again.sub(f"{{{part}}}", s) if j > i else s for j, s in enumerate(segs)]
    return "${DATA_ROOT}/" + "/".join(segs), text


def _joined(groups: list, root: Path, declared: list) -> list:
    """The file groups, with those that differ only by one folder and have the same columns as ONE source whose
    ``parts`` lists the folders (its ``members`` are the groups by themselves). A group a contract declares by itself stays."""
    alone = {P.relative(p) for p in declared if not P.parts_of(p)}
    families: dict = {}
    for g in groups:
        rel = P.relative(g["path_pattern"])
        if not P.tokens_of(rel) or rel in alone:
            continue
        for i in range(rel.count("/")):
            if made := _as_part(g["path_pattern"], i, PART_NAMES[0]):
                families.setdefault(made[0], []).append((made[1], g))
    out, used = [], set()
    for pattern, found in sorted(families.items(), key=lambda x: (-len(x[1]), x[0])):
        by_layout: dict = {}
        for text, g in found:
            if g["key"] not in used and (head := _header(root / sorted(g["files"])[-1])):
                by_layout.setdefault(head, []).append((text, g))
        for head, mine in by_layout.items():
            if len(mine) < 2:
                continue
            part = next((n for n in PART_NAMES if n not in {h.strip().lower() for h in head}), None)
            if part is None:
                continue
            pat = pattern.replace("{" + PART_NAMES[0] + "}", "{" + part + "}")
            used |= {g["key"] for _, g in mine}
            days = [g["date_range"] for _, g in mine if g["date_range"]]
            hints = {g["cadence_hint"] for _, g in mine}
            key = P.TOKEN_RE.sub("*", P.relative(pat))
            key = re.sub(r"\*(?:[-_.T]?\*)+", "*", key)
            out.append({"key": key, "kind": "files", "folder": key.split("{", 1)[0].rstrip("/"), "name": key.rsplit("/", 1)[-1],
                        "path_pattern": pat, "cadence_hint": hints.pop() if len(hints) == 1 else "daily",
                        "files": sorted(f for _, g in mine for f in g["files"]), "count": sum(g["count"] for _, g in mine),
                        "date_range": (min(d[0] for d in days), max(d[1] for d in days)) if days else None,
                        "parts": {part: sorted(t for t, _ in mine)}, "members": [g for _, g in sorted(mine, key=lambda x: x[0])]})
    return [g for g in groups if g["key"] not in used] + out


def _weekly(dates: list) -> bool:
    """Whether files named by a day come on one weekday only (three files at least, whole weeks apart)."""
    import datetime as dt
    days = sorted({dt.date(int(x[:4]), int(x[4:6]), int(x[6:8])) for d in dates if len(x := re.sub(r"\D", "", d)) == 8})
    return len(days) > 2 and all((b - a).days % 7 == 0 for a, b in zip(days, days[1:]))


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


_NESTED_MONTH = re.compile(r"(?:^|(?<=/))((?:19|20)\d{2})/(0[1-9]|1[0-2])(?=/|$)")


def coarse_folder(folder: str) -> tuple[str, str | None, str | None]:
    """The same for a folder path that carries a month (2027/03, 2027-03), a quarter or a year and nothing finer."""
    if m := next(iter(_NESTED_MONTH.finditer(folder)), None):
        return folder[:m.start()] + "{YYYY}/{MM}" + folder[m.end():], "month", m.group(0)
    return P.coarse(folder)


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
    base = re.sub(r"[^a-z0-9]+", "_", P.PART_RE.sub("", base).lower().replace("*", "")).strip("_")
    if s["kind"] == "table" and s["folder"]:
        base = f"{re.sub(r'[^a-z0-9]+', '_', s['folder'].lower()).strip('_')}_{base}"
    if not base or not base[0].isalpha():
        base = "p_" + base
    return base[:48]
