"""A model that reads the warehouse's own clock (brief X6, fault 12).

"Today" is the workspace's day: a workspace may be replaying a history, or live in another time zone
than the warehouse. A model asks for it with ``{{ pa_today() }}`` (docs/dbt-models.md); one that asks
the engine (``current_date``) counts from another day than every page of the system does. Generation
refuses such a model. One that exists already is a finding (``pipeline.own_clock``) whose fix is
staged for a person: this module finds the calls and writes the replacement."""
from __future__ import annotations

import re
from pathlib import Path

CHECK = "pipeline.own_clock"
FAMILY = "pipeline"
SOURCE_PREFIX = "pipeline."
CALLS = re.compile(
    r"(?<![\w.])(?:(current_date|current_timestamp|current_datetime|current_time|localtimestamp|localtime|"
    r"sysdate|systimestamp)\b|(now|today|getdate|get_current_timestamp|get_current_time)\s*\()", re.I)
TODAY = re.compile(r"(?<![\w])pa_today\s*\(")
_TAG = re.compile(r"\{\{(.*?)\}\}", re.S)


def without_comments(sql: str) -> str:
    return re.sub(r"--[^\n]*", " ", re.sub(r"/\*.*?\*/", " ", sql, flags=re.S))


def calls(sql: str) -> list:
    """The engine clock functions a query calls, also inside a macro's arguments (which are SQL text);
    a text literal of the query itself is not a call."""
    body = without_comments(sql)
    outside = re.sub(r"'(?:[^'\\]|\\.|'')*'", "''", _TAG.sub(" x ", body))
    found = [a or b for a, b in CALLS.findall(outside + " " + " ".join(_TAG.findall(body)))]
    return sorted({x.lower() for x in found})


def in_folder(folder: Path) -> dict:
    """{models/<name>.sql or tests/<name>.sql: [calls]} of a pipeline's folder."""
    out = {}
    for sub in ("models", "tests"):
        for p in sorted((Path(folder) / sub).glob("*.sql")):
            got = calls(p.read_text())
            if got:
                out[f"{sub}/{p.name}"] = got
    return out


def reads_today(folder: Path) -> bool:
    """Does the pipeline ask for the workspace's day (then its table is another one each day)?"""
    return any(TODAY.search(without_comments(p.read_text())) for sub in ("models", "tests")
               for p in sorted((Path(folder) / sub).glob("*.sql")))


def corrected(sql: str) -> str:
    """The query with the engine's date replaced by the workspace's day, where that can be done word
    for word; anything else (an instant: ``current_timestamp``) is left as it is."""
    q = r"[\"']"
    date = r"current_date(?:\s*\(\s*\))?"

    def tag(m):
        t = m.group(1)
        # "cast(current_date as " ~ pa_type('string') ~ ")"  and  'current_date'  as a macro's argument
        t = re.sub(rf"{q}\s*cast\(\s*{date}\s+as\s+{q}\s*~\s*pa_type\(\s*{q}string{q}\s*\)\s*~\s*{q}\s*\)\s*{q}",
                   "pa_today()", t, flags=re.I)
        t = re.sub(rf"{q}\s*{date}\s*{q}", "pa_today()", t, flags=re.I)
        return "{{" + t + "}}"
    parts, at = [], 0
    text = re.sub(rf"cast\(\s*{date}\s+as\s+\{{\{{\s*pa_type\(\s*{q}string{q}\s*\)\s*\}}\}}\s*\)", "{{ pa_today() }}", sql,
                  flags=re.I)
    for m in _TAG.finditer(text):
        parts += [_outside(text[at:m.start()], date), tag(m)]
        at = m.end()
    return "".join([*parts, _outside(text[at:], date)])


def _outside(text: str, date: str) -> str:
    keep = re.split(r"(--[^\n]*|'(?:[^'\\]|\\.|'')*')", text)               # comments and literals stay
    return "".join(k if i % 2 else re.sub(rf"(?<![\w.]){date}(?!\w)", "cast({{ pa_today() }} as {{ pa_type('date') }})",
                                          k, flags=re.I) for i, k in enumerate(keep))


def finding(pipeline_id: str, folder: Path) -> dict | None:
    """The run-health style finding of one pipeline (service.py: the poller), or None."""
    got = in_folder(folder)
    if not got:
        return None
    files = [f"pipelines/{pipeline_id}/{f}" for f in got]
    import hashlib
    fp = hashlib.sha1("".join((Path(folder) / f).read_text() for f in got).encode()).hexdigest()[:16]
    return {"source_id": SOURCE_PREFIX + pipeline_id, "check_id": CHECK, "family": FAMILY, "severity": "warn",
            "expected": {"today": "the workspace's day"}, "observed": {"calls": got, "models": files},
            "files": [], "fingerprint": f"own_clock:{fp}"}


def fix(settings, case) -> dict:
    """In the agent's place (healing/heal.py): the one change this finding needs, written into the
    staged copy; a person approves it like any other. When a call cannot be replaced word for word,
    nothing is claimed: the agent is asked instead (``None``)."""
    import json
    folder = case.staging / "pipelines" / case.pipeline_id
    was = in_folder(folder)
    made = {f: corrected((folder / f).read_text()) for f in was}
    if not was or any(calls(t) for t in made.values()):
        return None
    for f, t in made.items():
        (folder / f).write_text(t)
    names = ", ".join(sorted(was))
    (case.staging / "agent_out" / "diagnosis.md").write_text(
        f"{names} counted from the warehouse's own date ({', '.join(sorted({c for v in was.values() for c in v}))}). "
        "The workspace has its own day, which every page and every check uses, so the table counted from another day "
        "than the rest of the system.\n\nThe change replaces it with the workspace's day (`pa_today()`), and nothing "
        "else. The table is built again when that day changes.\n")
    (case.staging / "agent_out" / "decision.json").write_text(json.dumps(
        {"decision": "FIX", "root_cause": "the model reads the warehouse's own clock", "attempts": 1,
         "files_changed": sorted(f"pipelines/{case.pipeline_id}/{f}" for f in was), "by": "the system, without the agent"}))
    return {"ok": True, "error": None}
