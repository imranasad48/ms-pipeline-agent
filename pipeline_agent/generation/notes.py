"""What the agent that wrote a table wants its owner to know: the choices only the owner can make, where it drew a line in
time that the calculation depends on, and the warnings (brief AC, stage 4). Written by the agent into its job
(``staging/notes.json``), shown on the page of the build and on the table's page; no part of the pipeline, and nothing is
decided by it.

They describe the table as it is (brief AC2, stage 4): who changes the table hands them in anew as they are after the change
(``agent_out/notes.json`` of a proposal), and these take the place of the earlier ones when the change is approved
(``state/notes/<table>.json``). A change approved without them is named beside them."""
from __future__ import annotations

import datetime as dt
import json
import re
from pathlib import Path

FILE = "notes.json"
PARTS = ("decisions", "boundaries", "warnings")
HEADS = {"decisions": "Choices I made that only you can confirm", "boundaries": "Where I drew the line in time: only you can confirm it",
         "warnings": "What no check can show"}


def _lines(v) -> list:
    return [" ".join(str(x).split()) for x in ([v] if isinstance(v, str) else v if isinstance(v, list) else []) if str(x).strip()]


def of_file(path) -> dict | None:
    """The notes of one file; None when there is none that can be read."""
    try:
        doc = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None
    return {k: _lines(doc.get(k)) for k in PARTS if _lines(doc.get(k))} if isinstance(doc, dict) else None


def handed_in(path, pid: str, first: bool = False) -> dict | None:
    """The notes a change hands in for one table: {"<table's pipeline>": {...}}, or, for the ``first`` table it is about,
    the notes alone. None: it hands in none for this table."""
    doc = _doc(path)
    if isinstance(doc.get(pid), dict):
        return {k: _lines(doc[pid].get(k)) for k in PARTS if _lines(doc[pid].get(k))}
    return of_file(path) if first and set(doc) & set(PARTS) else None


def read(job_dir) -> dict:
    """{"decisions": [...], "boundaries": [...], "warnings": [...]} of one build ({} when it left none)."""
    return of_file(Path(job_dir) / "staging" / FILE) or {}


def _kept(root, pid: str) -> Path:
    return Path(root) / "state" / "notes" / f"{pid}.json"


def of_table(jobs_dir, pid: str, root=None) -> dict:
    """The notes as they hold for the table in use: those of the build it comes from, or of the newest change approved since.
    ``since``: [{"at", "what"}], the changes approved after these notes were written that brought none of their own."""
    job = built = None
    for f in sorted(Path(jobs_dir).glob("g-*/job.json"), reverse=True):
        try:
            job = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        if job.get("pipeline_id") == pid and job.get("status") == "succeeded" and (f.parent / "staging").is_dir():
            built = f.parent
            break
    out = read(built) if built else {}
    if root is None:
        return out
    try:
        rec = json.loads(_kept(root, pid).read_text())
    except (OSError, ValueError):
        return out
    if built and rec.get("job") != built.name:               # it was built anew since: those of that build hold
        return out
    now = of_file(_kept(root, pid).with_suffix(".now.json")) if rec.get("own") else out
    now = dict(now or {})
    return {**now, "since": rec["since"]} if rec.get("since") and now else now


def approved(jobs_dir, root, pid: str, new: dict | None, what: str) -> None:
    """A change of this table was approved. ``new``: the notes it hands in (None: none); ``what``: the change in one sentence."""
    job = next((f.parent.name for f in sorted(Path(jobs_dir).glob("g-*/job.json"), reverse=True)
                if (d := _doc(f)).get("pipeline_id") == pid and d.get("status") == "succeeded" and (f.parent / "staging").is_dir()), "")
    p = _kept(root, pid)
    p.parent.mkdir(parents=True, exist_ok=True)
    rec = _doc(p)
    if rec.get("job") != job:
        rec = {}
    if new is not None:
        p.with_suffix(".now.json").write_text(json.dumps(new, indent=1, ensure_ascii=False))
        rec = {"job": job, "own": True, "since": []}
    else:
        rec = {"job": job, "own": bool(rec.get("own")), "since": [*(rec.get("since") or []),
                                                                   {"at": dt.datetime.now().isoformat(timespec="seconds"), "what": " ".join(str(what or "").split())}]}
    p.write_text(json.dumps(rec, indent=1, ensure_ascii=False))


def _doc(f) -> dict:
    try:
        d = json.loads(Path(f).read_text())
    except (OSError, ValueError):
        return {}
    return d if isinstance(d, dict) else {}


# ------------------------------------------------------------------ a line in time the agent drew
_LINES = (("weeks or days of the week", re.compile(r"\b(?:date_trunc|extract|date_part|datetrunc|datepart|pa_\w+)\s*\([^()]*\b(?:week|isoweek|dow|isodow|dayofweek)\b"
                                                  r"|\b(?:dayofweek|isodow|weekday|weekofyear|yearweek|dayname)\s*\(", re.I)),
          ("parts of the day", re.compile(r"(?:\bhour\s*\([^()]*\)|\bextract\s*\(\s*hour\b[^()]*(?:\([^()]*\))?[^()]*\)|\b\w*hour\w*)\s*(?:[<>]=?|between\b|(?:not\s+)?in\s*\()", re.I)),
          ("seasons or parts of the year", re.compile(r"(?:\bmonth\s*\([^()]*\)|\bextract\s*\(\s*month\b[^()]*(?:\([^()]*\))?[^()]*\)|\b\w*month\w*)\s*(?:[<>]=?\s*\d|between\s*\d|(?:not\s+)?in\s*\(\s*\d)", re.I)),
          ("days that do not begin at midnight", re.compile(r"[-+]\s*interval\s*'?\s*\d+\s*'?\s*(?:hour|minute)s?\b", re.I)))


def lines_in_time(sql: str) -> list:
    """The ways in which a query cuts time where somebody had to choose the cut."""
    text = re.sub(r"--[^\n]*|/\*.*?\*/|\{#.*?#\}", " ", str(sql or ""), flags=re.S)
    return [what for what, rx in _LINES if rx.search(text)]


def unsaid(folder, notes: dict | None) -> list:
    """What a newly built table has to say about the lines in time its models draw."""
    if (notes or {}).get("boundaries"):
        return []
    cuts = sorted({w for f in sorted((Path(folder) / "models").glob("*.sql")) for w in lines_in_time(f.read_text())})
    return [f"the models divide time into {', '.join(cuts)}, and notes.json has no `boundaries`: say in one plain sentence for each where you "
            "drew the line (which day a week begins on, which hours or months belong together) and that the owner has to confirm it"] if cuts else []
