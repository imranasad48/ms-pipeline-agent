"""The books on files (brief AC, stage 1): every file under the data root is in exactly one state, with a
reason, and one that is in none is itself a finding.

    loaded      a load of a table read it as it is now
    waiting     for something that is named: it is still arriving, its day has not come, the next check or the
                next load has not looked at it yet, or its source is being connected
    held        an open finding keeps the loads that would read it from running
    refused     a load or a check could not read it; the finding says why
    set aside   the owner said that it is not for the tables (``policy/files.jsonl``), or it is a companion the
                readiness rule of a source reads (a marker, a checksum), or a file the operating system hides
    unplaced    none of these: no source is delivered under such a name, or it carries a day on which its source
                delivers nothing. The checking pass raises ``files.unplaced`` for it (detection/watch.py)

Which source a file BELONGS to is a rule only where the contract says it: its name fits the source's pattern
and its day is one of the source's. ``near`` is no such claim: it names the source whose files are named most
alike, so that the finding has a page and a table to stand beside.

The books on TABLES (brief AC2, stage 1): every table a person confirmed is built, being built, or not built with its
reason, until it is built, left out or removed by a person (``policy/tables.jsonl``, ``tables`` below).

Restricted names are dropped before anything else looks at them: never opened, never counted, never named.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
from dataclasses import dataclass, field
from difflib import SequenceMatcher
from pathlib import Path

from .contracts import periods as P

LOADED, WAITING, HELD, REFUSED, ASIDE, UNPLACED = "loaded", "waiting", "held", "refused", "set aside", "unplaced"
STATES = (UNPLACED, REFUSED, HELD, WAITING, LOADED, ASIDE)      # the order a page lists them in
PLACED, COMPANION, HIDDEN = "placed", "companion", "hidden"     # what a name says by itself
CHECK, FAMILY, PERIOD = "files.unplaced", "files", "files"      # one finding per source, not one per period
FILE = "files.jsonl"
DAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")


def as_it_came(entry: dict) -> str:
    """How a source was delivered until a day (one entry of the contract's ``earlier``), in words. An entry names only
    what was different then, so any of the three may be absent."""
    from .contracts import periods as P
    said = []
    if entry.get("path_pattern"):
        said.append(f"named “{P.relative(entry['path_pattern'])}”")
    if entry.get("cadence"):
        said.append(f"coming {entry.get('rhythm') or entry['cadence']}")
    if entry.get("weekday") is not None:
        said.append(f"on {DAYS[int(entry['weekday'])]}s")
    return ", ".join(said) or "otherwise"
BY_NAME, BY_DATE, BY_DAY, BY_PART = P.BY_NAME, P.BY_DATE, P.BY_DAY, P.BY_PART     # why a file has no place


def shape(rel: str) -> str:
    """A path with every number in it replaced: files that are named alike have the same."""
    return re.sub(r"\d+", "#", str(rel))


# ------------------------------------------------------------------ what the owner set aside
def path(root) -> Path:
    return Path(root) / "policy" / FILE


def _read(root) -> list:
    out = []
    try:
        lines = path(root).read_text().splitlines()
    except OSError:
        return out
    for ln in lines:
        try:
            out.append(json.loads(ln))
        except ValueError:
            continue                                     # a line cut off while it was written
    return out


def _add(root, rec: dict) -> dict:
    p = path(root)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
    return rec


def set_aside(root, files, by: str, why: str, like: bool = False) -> list:
    """These files are not for the tables. ``like``: and every later one that is named like one of them (the
    same name but for its numbers). Said once: what is set aside already is not written again."""
    now, have = dt.datetime.now().isoformat(timespec="seconds"), aside(root)
    keys = sorted({("like:" + shape(f)) if like else ("file:" + str(f)) for f in files})
    return [_add(root, {"op": "set_aside", "key": k, "by": by, "why": why, "at": now,
                        "files": sorted(f for f in files if covers(k, f))}) for k in keys if k not in have]


def take_back(root, key: str, by: str) -> dict:
    rec = aside(root).get(key)
    if rec is None:
        raise ValueError("this is not in the list of what is set aside any more")
    return _add(root, {"op": "take_back", "key": key, "by": by, "at": dt.datetime.now().isoformat(timespec="seconds")})


def aside(root) -> dict:
    """{key: record} of what is set aside now, oldest first."""
    out: dict = {}
    for r in _read(root) if root is not None else []:
        if r.get("op") == "set_aside" and r.get("key"):
            out[r["key"]] = r
        elif r.get("op") == "take_back":
            out.pop(r.get("key"), None)
    return out


def covers(key: str, rel: str) -> bool:
    kind, _, what = key.partition(":")
    return what == (shape(rel) if kind == "like" else rel)


# ------------------------------------------------------------------ where a file belongs
def evidence_of(st) -> str:
    """What a file is known by while it has no place: its size and its time of change."""
    return f"{st.st_size}:{st.st_mtime_ns}"


@dataclass
class Place:
    rel: str
    kind: str                                    # placed, companion, hidden, set aside, waiting, unplaced
    sources: list = field(default_factory=list)  # the sources that read it (placed), or whose companion it is
    why: str = ""                                # unplaced: BY_NAME, BY_DATE, BY_DAY; set aside: the record's key
    near: str = ""                               # unplaced: the source named most alike
    size: int = 0
    mtime_ns: int = 0
    day: str = ""                                # the day its name carries, when it carries one
    parts: tuple = ()                            # the parts of its path a source's pattern names

    @property
    def evidence(self) -> str:
        return f"{self.size}:{self.mtime_ns}"


def walk(data_root, restricted=()):
    """(data-root-relative path, hidden) of every file; restricted names are passed over by name."""
    from .workspace import is_restricted
    root = Path(data_root)
    for folder, dirs, names in os.walk(root):
        dirs[:] = sorted(d for d in dirs if not is_restricted(d, restricted))
        under = Path(folder).relative_to(root).parts
        for n in sorted(names):
            if not is_restricted(n, restricted):
                yield "/".join((*under, n)), n.startswith(".") or any(p.startswith(".") for p in under)


def _companions(spec, rel: str) -> list:
    from . import readiness as R
    return [R.beside(Path(rel), pat).as_posix() for pat in R.companion_patterns(spec)]


def nearest(specs: dict, rel: str) -> str:
    """The source whose files are named most alike ("" without sources). A likeness of names, no more."""
    from .contracts.periods import ANY_RE, relative
    want = shape(rel)

    def like(sid):
        other = shape(ANY_RE.sub("0", relative(specs[sid].path_pattern)))
        same = Path(want).parent == Path(other).parent
        return (same, SequenceMatcher(None, want, other, autojunk=False).ratio())
    return max(sorted(specs), key=like, default="")


def places(specs: dict, data_root, restricted=(), root=None, coming=()) -> list:
    """Where every file under the data root belongs, by its name alone (``Place``), in the order of the names.
    ``root``: the workspace (what its owner set aside). ``coming``: the path patterns of sources that are being
    connected now (setup): their files wait for that."""
    rxs: dict = {}
    soon = [P.compile_pattern(p) for p in coming]
    said = aside(root)
    base, out, near, beside = Path(data_root), [], {}, {}
    for rel, hidden in walk(base, restricted):
        try:
            st = (base / rel).stat()
        except OSError:
            continue                                     # gone, or a link to nothing
        p = Place(rel, UNPLACED, why=BY_NAME, size=st.st_size, mtime_ns=st.st_mtime_ns)
        out.append(p)
        for sid, spec in specs.items():
            per, why = P.place(spec, rel, rxs)
            if why:
                if why != BY_NAME:
                    p.why, p.near, p.day = why, sid, per.day.isoformat() if per and per.day else ""
                    p.parts = per.parts if per else ()
                continue
            p.kind, p.why, p.near = PLACED, "", ""
            p.sources.append(sid)
            for c in _companions(spec, rel):
                beside.setdefault(c, []).append(sid)
        if p.kind == UNPLACED:
            key = next((k for k in said if covers(k, rel)), None)
            if key is not None:
                p.kind, p.why = ASIDE, key
            elif hidden:
                p.kind, p.why = HIDDEN, ""
            elif any(r.fullmatch(rel) for r in soon):
                p.kind, p.why = WAITING, "its source is being connected"
    for p in out:
        if p.kind == UNPLACED and p.rel in beside:
            p.kind, p.why, p.near, p.sources = COMPANION, "", "", beside[p.rel]
        elif p.kind == UNPLACED and not p.near:
            sh = shape(p.rel)
            p.near = near[sh] if sh in near else near.setdefault(sh, nearest(specs, p.rel))
    return out


def reason(p: Place, spec=None) -> str:
    """Why a file has no place, as a fact about its name."""
    name = p.rel.rsplit("/", 1)[-1]
    if p.why == BY_DAY and p.day and spec is not None and getattr(spec, "weekday", None) is not None:
        d = dt.date.fromisoformat(p.day)
        return (f"“{name}” is dated {DAYS[d.weekday()]}, {d.day} {d:%B %Y}, and the files of this source are expected "
                f"on {DAYS[spec.at(d).weekday]}s")
    if p.why == BY_PART and spec is not None:
        new = [(k, v) for k, v in p.parts if v not in (spec.parts.get(k) or ())]
        said = " and ".join(f"“{v}” in the place of the {k.replace('_', ' ')}" for k, v in new)
        return f"“{p.rel}” is named like the files of this source, with {said}: that is none of the known ones"
    if p.why == BY_DATE:
        return f"“{name}” is named like the files of this source, but what stands in the place of the date is no date"
    from .profiling.profile import FORMAT_BY_EXT
    from .profiling.catalog import SQLITE_EXT
    ext = Path(name).suffix.lower()
    if ext not in FORMAT_BY_EXT and ext not in SQLITE_EXT:
        return (f"“{name}” is no file this system can read ({ext or 'it has no extension'}): that is a limit of the "
                "system, not of your data")
    return f"“{name}” is not named like the files of any source"


def could_be(p: Place, spec) -> bool:
    """May the source itself have changed how it delivers? Then it is a question of why, and the agent is asked: the
    name fits and the day or a part of the path does not, or it is a file of the source's own format (by its ending).
    Anything else is not something a change of this source could take in."""
    return p.why in (BY_DATE, BY_DAY, BY_PART) or \
        Path(p.rel).suffix.lower() == Path(P.ANY_RE.sub("0", P.relative(spec.path_pattern))).suffix.lower()


def finding(sid: str, spec, files: list, cfg: dict) -> dict:
    """The one finding of the files without a place beside one source."""
    from .detection.config import resolve_severity
    files = sorted(files, key=lambda p: p.rel)
    why: dict = {}
    for p in files:
        why[p.why] = why.get(p.why, 0) + 1
    exp = {"files_named": P.relative(spec.path_pattern), "cadence": spec.cadence}
    if getattr(spec, "weekday", None) is not None and spec.cadence == "weekly":
        exp["weekday"] = DAYS[spec.weekday]
    return {"check_id": CHECK, "family": FAMILY, "severity": resolve_severity(cfg, CHECK), "expected": exp,
            "observed": {"files": len(files), "why": why, "like_the_source": any(could_be(p, spec) for p in files),
                         "per_file": {p.rel: {"text": reason(p, spec), "why": p.why, **({"day": p.day} if p.day else {})}
                                      for p in files[:cfg["files"]["named_in_finding"]]}},
            "files": [p.rel for p in files]}


# ------------------------------------------------------------------ the pass's side
def judge(specs: dict, data_root, restricted, root, cfg: dict, coming=(), arriving=lambda p: False) -> dict:
    """{"places": [...], "findings": {source id: finding}}. ``arriving(place)``: is an unplaced file still being
    written? It waits then, like any other file that is."""
    got = places(specs, data_root, restricted, root, coming)
    by: dict = {}
    for p in got:
        if p.kind == UNPLACED and arriving(p):
            p.kind, p.why, p.near = WAITING, "it is still arriving", ""
        if p.kind == UNPLACED and p.near in specs:
            by.setdefault(p.near, []).append(p)
    return {"places": got, "findings": {sid: finding(sid, specs[sid], ps, cfg) for sid, ps in sorted(by.items())},
            "evidence": {sid: {p.rel: p.evidence for p in ps} for sid, ps in by.items()}}


def summary(books: dict) -> dict:
    """What a pass says of the files, for the service to keep: how many of each kind, and every file without a
    place with what it was (a page can then tell a file no pass has seen from one that was looked at)."""
    kinds: dict = {}
    for p in books["places"]:
        kinds[p.kind] = kinds.get(p.kind, 0) + 1
    return {"kinds": kinds, "unplaced": {p.rel: p.evidence for p in books["places"] if p.kind == UNPLACED}}


def coming(ws) -> list:
    """The path patterns of the sources setup is connecting now: their files have a place as soon as it is done."""
    from .setup import session as S
    try:
        doc = json.loads((S.folder(ws) / "session.json").read_text())
    except (OSError, ValueError):
        return []
    if ((doc.get("build") or {}).get("status")) != "running":
        return []
    return [p for s in (doc.get("sources") or {}).values() if (p := str((s.get("facts") or {}).get("pattern") or ""))]


# ------------------------------------------------------------------ the tables a person asked for
TABLES = "tables.jsonl"
CONFIRMED, BUILT, FAILED, LEFT_OUT, GONE = "confirmed", "built", "failed", "left out", "removed"
MAKING, MISSING = "being built", "not built"


def table_says(root, op: str, table: str, **more) -> None:
    """One line in the books on tables: a person confirmed it, it is built, its build failed (``why``), a person left it
    out or removed it."""
    p = Path(root) / "policy" / TABLES
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a") as fh:
        fh.write(json.dumps({"op": op, "table": table, "at": dt.datetime.now().isoformat(timespec="seconds"),
                             **{k: v for k, v in more.items() if v}}, ensure_ascii=False, default=str) + "\n")


def _confirmed(root) -> dict:
    """{table: what the books say of it now}; a workspace that confirmed its tables before there were books on them is
    read from its setup conversation."""
    out: dict = {}
    try:
        b = json.loads((Path(root) / "state" / "setup" / "session.json").read_text()).get("build") or {}
        for tid, t in (b.get("tables") or {}).items():
            out[tid] = {"table": tid, "name": t.get("name") or tid, "why": t.get("said") or "" if t.get("status") == "failed" else "",
                        "at": t.get("finished_at") or b.get("started_at") or "", "op": CONFIRMED, "setup": True}
    except (OSError, ValueError, AttributeError):
        pass
    try:
        lines = (Path(root) / "policy" / TABLES).read_text().splitlines()
    except OSError:
        lines = []
    for ln in lines:
        try:
            r = json.loads(ln)
        except ValueError:
            continue                                     # a line cut off while it was written
        if r.get("op") in (LEFT_OUT, GONE):
            out.pop(r.get("table"), None)
        elif r.get("table"):
            out[r["table"]] = {**out.get(r["table"], {}), "why": "", **r}
    return out


def in_work(root) -> set:
    """The tables the setup's build has still to do, or is doing."""
    try:
        b = json.loads((Path(root) / "state" / "setup" / "session.json").read_text()).get("build") or {}
    except (OSError, ValueError, AttributeError):
        return set()
    return {k for k, t in (b.get("tables") or {}).items() if t.get("status") in ("waiting", "running")} if b.get("status") == "running" else set()


def missing(root, contracts, making=()) -> list:
    """The tables a person confirmed that are not there: [{"table", "name", "state", "why", "at"}]. That a table is there
    is asked of the contracts, not of what was written down; ``making``: the ones a job works on now."""
    busy = set(making) | in_work(root)
    out = []
    for tid, r in _confirmed(root).items():
        if (Path(contracts) / f"{tid}.yaml").is_file():
            continue
        out.append({"table": tid, "name": r.get("name") or tid, "at": r.get("at") or "", "job": r.get("job") or "", "setup": bool(r.get("setup")),
                    "state": MAKING if tid in busy else MISSING,
                    "why": "" if tid in busy else r.get("why") or "Its build did not finish."})
    return sorted(out, key=lambda x: (x["state"] == MAKING, x["name"]))
