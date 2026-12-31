"""What the connected data holds, by fixed rules: the sources the system can read, the files it
cannot (each named with the reason, never skipped silently), the facts of each source as the
deterministic profile states them, and real sample rows.

Nothing here guesses and nothing here calls a model. The catalog (profiling/catalog.py) finds the
sources, the profile (profiling/profile.py) measures them, and the rows are read by the same readers
detection and the runtime use. Restricted file names are dropped by name before anything is opened.
"""
from __future__ import annotations

import re
from pathlib import Path

import yaml

from ..contracts import periods as P
from ..profiling import profile as PR
from ..profiling.catalog import SQLITE_EXT, build_catalog

FORMAT_WORDS = {"csv": "text files with one record per line (CSV)", "json": "JSON documents",
                "jsonl": "JSON files with one record per line", "xlsx": "Excel workbooks (.xlsx)",
                "sqlite": "a table of a database file (SQLite)"}
READS = "text files (.csv, .tsv, .txt), JSON (.json, .jsonl, .ndjson), Excel workbooks (.xlsx) and SQLite database files (.db, .sqlite)"
SCHEDULES = ("a new file every hour, every day or every week (the date is read from the file's name or its folder), "
             "files that arrive now and then, and files or database tables that are simply there")
ARRIVES = {"hourly": "every hour", "daily": "every day", "weekly": "every week",
           "irregular": "now and then, on no fixed schedule", "static": "it is simply there: no schedule"}
SAMPLE_ROWS = 5
SAID = "said_of_sources.json"
MAX_SOURCES = 30
_MONTH = re.compile(r"(?<!\d)(?:19|20)\d\d[-_.]?(?:0[1-9]|1[0-2])(?!\d)")
_QUARTER = re.compile(r"(?<!\d)(?:19|20)\d\d[-_.]?[Qq][1-4](?!\d)")
_YEAR = re.compile(r"(?<!\d)(?:19|20)\d\d(?!\d)")


class ConnectError(ValueError):
    """What the person gave cannot be connected; the message says why, in plain words."""


def locate(text: str, repo_root: Path | None = None) -> dict:
    """The folder (or database file) a person typed, as {"root", "only", "said"}. ``only``: the one
    file to read when a database file was given (its folder is the data root)."""
    raw = str(text or "").strip().strip('"').strip("'")
    if not raw:
        raise ConnectError("Type the folder your files are in, or the path of a database file.")
    p = Path(raw).expanduser()
    if not p.is_absolute():
        raise ConnectError("Give the whole path, starting from the top of this computer (for example "
                           "/Users/you/Documents/data).")
    try:
        p = p.resolve()
    except OSError:
        raise ConnectError("That path cannot be read on this computer.") from None
    if not p.exists():
        raise ConnectError("There is nothing at that path on this computer. Check the spelling.")
    only = None
    if p.is_file():
        if p.suffix.lower() not in SQLITE_EXT:
            raise ConnectError(f"That is a single {p.suffix or 'unnamed'} file. Give the folder it is in, or a database "
                               "file (.db, .sqlite).")
        only, p = p.name, p.parent
    repo = repo_root or Path(__file__).resolve().parents[2]
    if p == repo or repo in p.parents:
        raise ConnectError("That folder is inside the system's own program folder. Keep your data somewhere else.")
    return {"root": str(p), "only": only,
            "said": f"the database file {only}" if only else f"the folder {p.name}"}


def _shape(name: str) -> str:
    return re.sub(r"\d+", "#", name)


def _unsupported_schedule(names: list) -> str:
    """Why files whose names differ only by digits carry no period the system can read."""
    late = [P.year_last(n) for n in names]
    if all(late):
        why = P.order_of((x[2], x[4], x[5]) for x in late)[1]
        if why:
            return why + ". Rename them with the year first (2027-03-04) and they are read"
    if all(_MONTH.search(n) for n in names) and not any(P.infer_pattern(n)[2] for n in names):
        return "their names carry a month (one file a month)"
    if all(_QUARTER.search(n) for n in names):
        return "their names carry a quarter (one file a quarter)"
    if all(_YEAR.search(n) for n in names):
        return "their names carry a year but no day or week"
    return "their names differ by a number that is not a date the system can read"


def survey(data_root, contracts_dir, restricted=(), only: str | None = None, apart=()) -> dict:
    """{"sources": [catalog entry + words], "unreadable": [{"what", "files", "why", "paths"}], "covered": [...]}.
    A source is one the system can read and schedule; everything else under the folder is listed in
    ``unreadable`` with the reason. Folders with the same columns are one source with the folder as a column, except
    the ones in ``apart`` (their keys), which the person wants as one source each. ``covered``: sources a pipeline of the workspace reads already."""
    from ..contracts import kinds as K
    root = Path(data_root)
    catalog = build_catalog(root, Path(contracts_dir), restricted)
    lands = {p.stem for p in Path(contracts_dir).glob("*.yaml")
             if "landing:" in p.read_text() and K.is_landing(yaml.safe_load(p.read_text()))} \
        if Path(contracts_dir).is_dir() else set()       # landed is not "a table is built from it"
    catalog = [x for c in catalog for x in (c["members"] if c["key"] in set(apart) and c.get("members") else [c])]
    if only:
        catalog = [c for c in catalog if (c.get("file") or "") == only]
    sources, unreadable, covered = [], [], []
    paths: dict = {}                                    # {source key: its files}
    loose: dict = {}                                    # undated single files of one folder, by the shape of their name
    for c in catalog:
        if c["kind"] == "files" and c["count"] == 1 and not c.get("date_range"):
            loose.setdefault((c["folder"], _shape(c["name"])), []).append(c)
    series = {id(c) for (_, shape), group in loose.items() if len(group) >= 3 and "#" in shape for c in group}
    for (folder, shape), group in sorted(loose.items()):
        if len(group) >= 3 and "#" in shape:
            names = sorted(c["name"] for c in group)
            unreadable.append({"what": f"{folder + '/' if folder else ''}{shape.replace('#', '…')}", "files": len(group),
                               "paths": sorted(f for c in group for f in c["files"]), "example": names[0],
                               "why": f"These {len(group)} files look like one source that is delivered on a schedule, but "
                                      f"{_unsupported_schedule(names)}. The system schedules {SCHEDULES}. Monthly and "
                                      "quarterly files are not supported yet."})
    for c in catalog:
        if id(c) in series:
            continue
        ext = Path(c["name"]).suffix.lower()
        fmt = "sqlite" if c["kind"] == "table" else PR.FORMAT_BY_EXT.get(ext)
        if fmt is None:
            unreadable.append({"what": c["key"], "files": c.get("count") or 1, "example": (c.get("files") or [""])[0],
                               "paths": list(c.get("files") or []),
                               "why": f"The system cannot read {ext or 'files without an extension'} files yet. It reads "
                                      f"{READS}."})
            continue
        paths[c["key"]] = list(c.get("files") or [])
        entry = {"key": c["key"], "id": c["suggest"], "kind": c["kind"], "format": fmt,
                 "format_words": FORMAT_WORDS[fmt], "files": c.get("count") or 1,
                 "cadence": c.get("cadence_hint") or "static", "date_range": c.get("date_range"),
                 **({"parts": c["parts"]} if c.get("parts") else {}),
                 "covered_by": [p for p in c.get("covered_by") or [] if p not in lands]}
        (covered if entry["covered_by"] else sources).append(entry)
    if len(sources) > MAX_SOURCES:
        extra = sources[MAX_SOURCES:]
        sources = sources[:MAX_SOURCES]
        unreadable.append({"paths": sorted({f for s in extra for f in paths[s["key"]]}), "what": f"{len(extra)} more sources", "files": sum(s["files"] for s in extra), "example": extra[0]["key"],
                           "why": f"One setup conversation takes at most {MAX_SOURCES} sources. Connect a smaller folder, "
                                  "or add the rest afterwards from Settings."})
    ids: dict = {}
    for s in sources:                                    # two sources may suggest the same id: keep them apart
        n = ids.get(s["id"], 0)
        ids[s["id"]] = n + 1
        if n:
            s["id"] = f"{s['id']}_{n + 1}"[:48]
    return {"sources": sources, "unreadable": unreadable, "covered": covered}


# ------------------------------------------------------------------ the facts of each source
def _cadence(prof: dict, hint: str) -> str:
    said = str((prof.get("periods") or {}).get("suggests") or "")
    for word in ("hourly", "daily", "weekly", "irregular"):
        if said.startswith(word):
            return word
    return hint if hint in ARRIVES else "static"


def arrives(cadence: str, weekday: str | None = None) -> str:
    return ARRIVES[cadence] + (f", on {weekday}s" if weekday and cadence == "weekly" else "")


def _days(span, periods: dict) -> dict:
    """What the dates in the files' names say of the rhythm: on which weekdays they fall, and whether days are left out."""
    return {"weekdays": periods.get("weekdays") or [], "missing": periods.get("missing_days"), "files": periods.get("distinct_periods") or 0,
            "granularity": periods.get("granularity")}


def rhythm_fits(told: dict, f: dict) -> str:
    """Why a rhythm the person states cannot be right for the files that are here ("" when it can)."""
    d, cad = f.get("days") or {}, told.get("cadence")
    gran = d.get("granularity")
    if gran is None:
        return "the files carry no date, so nothing can be expected on a day"
    if cad == "hourly" and gran != "hour":
        return "the files' names carry no hour"
    if cad == "daily" and gran != "day":
        return "the files' names do not carry a day" if gran == "week" else "the files' names carry an hour"
    if cad == "daily" and d.get("missing"):
        return f"{d['missing']:,} days between the first and the last file have none"
    if cad == "weekly" and gran == "hour":
        return "the files' names carry an hour"
    if cad == "weekly" and gran == "day" and d.get("weekdays") not in ([], [told.get("weekday")]):
        return "the dates in the files' names fall on " + " and ".join(d["weekdays"])
    return ""


def as_told(f: dict, told: dict | None) -> dict:
    """The facts of a source with the rhythm the person stated in the place of the one that was read from the files."""
    if not told or rhythm_fits(told, f):
        return f
    return {**f, "cadence": told["cadence"], "arrives": arrives(told["cadence"], told.get("weekday")), "rhythm_told": True}


def keep_said(ws, doc: dict) -> None:
    """What the person said of each source and no file can show, for the jobs that build from it (generation/job.py):
    {catalog key: {"time_zone", "cadence", "weekday"}} in state/setup/said_of_sources.json."""
    import json
    from . import session as S
    out = {}
    for k, s in (doc.get("sources") or {}).items():
        u = s.get("understanding") or {}
        said = {**({"time_zone": u["time_zone"]} if u.get("time_zone") else {}), **(u.get("arrives") or {})}
        if said:
            out[k] = said
    at = S.folder(ws) / SAID
    old = json.loads(at.read_text()) if at.is_file() else {}
    at.write_text(json.dumps({**old, **out}, indent=1, ensure_ascii=False))


def said_of(workspace_root) -> dict:
    import json
    try:
        return json.loads((Path(workspace_root) / "state" / "setup" / SAID).read_text())
    except (OSError, ValueError):
        return {}


def facts(prof: dict, entry: dict) -> dict:
    """What the profile states about one source, in the shape the conversation uses. Every value
    here was measured on the files."""
    cadence = _cadence(prof, entry.get("cadence") or "static")
    arr = (prof.get("arrival") or {})
    hours = (arr.get("hours_after") or {}).get("p95")
    days = _days(entry.get("date_range"), prof.get("periods") or {})
    per = prof.get("periods") or {}
    named = per.get("weekdays") or []                    # the day in the names comes before the day the files were put here
    weekday = named[0] if len(named) == 1 else max(arr.get("arrival_weekday") or {}, key=(arr.get("arrival_weekday") or {}).get, default=None)
    cols = [{"name": c["name"], "type": c.get("type"), "examples": [str(x) for x in (c.get("examples") or [])[:3]],
             "null_rate": c.get("null_rate"), "min": c.get("min"), "max": c.get("max"), "distinct": c.get("distinct"),
             **({"missing_values": c["missing_values"]} if c.get("missing_values") else {}),
             **({"written_as": c["written_as"]} if c.get("written_as") else {}),
             **({"says_no_zone": True} if c.get("says_no_zone") else {}),
             **({"role": c["role"], "role_why": c.get("role_why")} if c.get("role") else {})}
            for c in prof.get("columns") or []]
    names = {c["name"] for c in cols}
    keys = [list(k["columns"]) for k in prof.get("candidate_keys") or [] if set(k.get("columns") or []) <= names]
    links, seen = [], set()
    for r in prof.get("references") or []:
        if not r.get("parent_column_unique_within_each_file"):
            continue                                     # the other side must name its records one by one
        k = (r.get("column"), r.get("parent"), r.get("parent_column"))
        if k in seen or r.get("column") not in names:
            continue
        seen.add(k)
        links.append({"column": r["column"], "to": r["parent"], "to_column": r["parent_column"],
                      "share": r.get("child_values_inside")})
    rows = (prof.get("rows") or {})
    return {"cadence": cadence, "arrives": arrives(cadence, weekday), "days": days,
            **({"parts": prof["parts"]} if prof.get("parts") else {}),
            "arrival_hours": hours if isinstance(hours, (int, float)) and 0 <= hours <= 24 * 21 else None, "first": per.get("first"), "last": per.get("last"),
            "rows_per_file": (rows.get("per_file") or {}).get("median"), "rows_total": rows.get("estimated_total"),
            "columns": cols, "keys": keys, "links": links,
            "delivery": str((prof.get("delivery") or {}).get("reading") or ""),
            "pattern": str((prof.get("files") or {}).get("path_pattern") or "").split("  (")[0],
            "reader": dict((prof.get("reader") or {}).get("suggested_options") or {}),
            "last_file": (prof.get("files") or {}).get("last"), "note": str(prof.get("note") or "")}


def profile(data_root, contracts_dir, restricted, sources: list) -> tuple[dict, dict]:
    """(the profile document, {key: facts}) of the surveyed sources."""
    doc = PR.profile_sources([s["key"] for s in sources], Path(data_root), Path(contracts_dir), restricted)
    by_key = {p["key"]: p for p in doc["sources"]}
    return doc, {s["key"]: facts(by_key[s["key"]], s) for s in sources if s["key"] in by_key}


def sample(data_root, source: dict, restricted=(), n: int = SAMPLE_ROWS) -> dict:
    """{"columns": [...], "rows": [[...]], "file": name} real rows of the source's newest file, read
    by the readers. Empty when the file cannot be read."""
    f = source.get("facts") or {}
    rel = f.get("last_file")
    if not rel or not f.get("pattern"):
        return {"columns": [], "rows": [], "file": ""}
    try:
        spec = PR._spec(source["format"], f["pattern"], {c["name"]: "string" for c in f.get("columns") or []},
                        f.get("reader") or {}, f.get("parts"))
        got = PR._read(spec, Path(data_root), rel, PR._tokens())
    except Exception:                                    # noqa: BLE001  (a preview shows less; it never fails)
        return {"columns": [], "rows": [], "file": Path(rel).name}
    cols = [c["name"] for c in f.get("columns") or [] if c["name"] in (got.columns or [])] or list(got.columns or [])
    rows = [["" if r.get(c) is None else str(r.get(c)) for c in cols] for r in (got.records or [])[:n]]
    return {"columns": cols, "rows": rows, "file": Path(rel).name}


def signature(data_root, restricted=()) -> str:
    """What the folder holds now, as one short value: it changes when a file is added, removed,
    rewritten or re-dated (the profile is then taken again)."""
    import hashlib
    from ..workspace import is_restricted
    h, root, n = hashlib.sha256(), Path(data_root), 0
    for p in sorted(root.rglob("*")):
        if n >= 50000:
            break
        if p.is_file() and not is_restricted(p.name, restricted):
            st = p.stat()
            h.update(f"{p.relative_to(root).as_posix()}|{st.st_size}|{int(st.st_mtime)}\n".encode())
            n += 1
    return h.hexdigest()[:20]
