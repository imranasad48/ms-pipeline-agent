"""What the owner of a source says about its delivery (brief AC, stage 5): how often and on which day it comes, how its files are
named, whose clock its times are, and whether a word in a column is a value or stands for none (brief AC2, stage 2). Said on the page of the source, it goes the way every change of a contract goes:
written into the staged declaration, tried on all the files, shown with what it does to every table, approved.

No agent is involved. What makes it right is that the owner says it; the rules look that every file keeps (or gets)
its place under it, and that nothing else in the tables changes.

    asked = {"source": id, "set": {"schedule": {...}, "weekday": 0-6, "path_pattern": "...", "time_zone": "...", "words": {column: {word: "value" | "none"}}},
             "since": "YYYY-MM-DD" or "",
             "said": the change in one sentence, "by": who}"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import yaml

from .. import ledger as LEDGER
from .. import moments as MO
from .. import rhythm as R
from ..contracts import periods as P
from ..contracts import shared as SH

DAYS = LEDGER.DAYS
KEY = "owner:"                         # validation key: the contract says what the owner said, and every file keeps its place


def asked(case) -> dict | None:
    """The change the owner asked for in this case (None: the case is about something else)."""
    for t in case.targets or [case.incident]:
        if got := of(t):
            return got
    return None


def of(incident: dict) -> dict | None:
    try:
        return (json.loads(incident.get("observed_json") or "{}") or {}).get("source_change") or None
    except (TypeError, ValueError):
        return None


def declaration(contracts: Path, sid: str) -> tuple[Path, dict]:
    """(the file that declares a source, its declaration)."""
    own = SH.path(contracts)
    if sid in (decls := SH.declarations(contracts)):
        return own, dict(decls[sid])
    for p in sorted(Path(contracts).glob("*.yaml")):
        for s in (yaml.safe_load(p.read_text()) or {}).get("sources") or []:
            if isinstance(s, dict) and s.get("id") == sid:
                return p, dict(s)
    raise ValueError("this source is declared nowhere")


def chosen(contracts, sid: str, form: dict, who: str, today: dt.date, files: list | None = None) -> dict:
    """What the form of the source's page says, checked (``files``: the source's own, by their paths). ValueError tells in plain words what is not right with it."""
    from ..contracts.schema import validate_contract
    _, decl = declaration(Path(contracts), sid)
    sch, now, said = decl.get("schedule") or {}, {}, []
    if (comes := _comes(decl, form, files)) is not None:
        now["schedule"], path, text = comes
        said.append(text)
        if path:
            now["path_pattern"] = path
            said.append(f"its files are named “{P.relative(path)}”")
        sch = now["schedule"]
    day = str(form.get("weekday") or "")
    if day != "" and "schedule" not in now and int(sch.get("weekday", -1)) != int(day):
        if sch.get("cadence") != "weekly" or "WW" in P.tokens_of(decl["path_pattern"]) and "DD" not in P.tokens_of(decl["path_pattern"]):
            raise ValueError("only a source that comes every week has a day of the week")
        now["weekday"] = int(day)
        said.append(f"its files come on {DAYS[int(day)]}s")
    pattern = str(form.get("pattern") or "").strip().lstrip("/")
    if pattern and pattern != P.relative(decl["path_pattern"]) and pattern != P.relative(now.get("path_pattern") or ""):
        try:
            P.check_pattern(pattern, sch.get("cadence") or "static")
        except P.PatternError as ex:
            raise ValueError(f"the names cannot be written like that: {ex}") from None
        now["path_pattern"] = P.DATA_ROOT_VAR + "/" + pattern
        said.append(f"its files are named “{pattern}”")
    zone = str(form.get("zone") or "").strip()
    if zone and zone != str(decl.get("time_zone") or ""):
        if zone != MO.UNKNOWN and not MO.known(zone):
            raise ValueError("choose a time zone from the list")
        now["time_zone"] = zone
        said.append("nobody knows whose clock its times are" if zone == MO.UNKNOWN else f"its times are the clock of {zone.replace('_', ' ')}")
    if str(form.get("word") or "").strip():
        now["words"], text = _word(decl, str(form.get("column") or ""), str(form["word"]).strip(), str(form.get("means") or ""))
        said.append(text)
    if not now:
        raise ValueError("nothing is different from what is expected of this source already")
    since = str(form.get("since") or "").strip()
    if since and (not {"weekday", "path_pattern", "schedule"} & set(now) or "static" in ((decl.get("schedule") or {}).get("cadence"), sch.get("cadence"))
                  or _the_same_days(decl.get("schedule") or {}, now)):
        since = ""
    if since:
        try:
            first = dt.date.fromisoformat(since)
        except ValueError:
            raise ValueError("write the day from which this holds as a date") from None
        if first > today + dt.timedelta(days=366):
            raise ValueError("the day from which this holds is more than a year ahead")
        last = max((e["until"] for e in decl.get("earlier") or []), key=str, default=None)
        if last is not None and str(last) >= since:
            raise ValueError(f"how this source came until {last} is written down already; the day from which this holds has to be after it")
    out = {"source": sid, "set": now, "since": since, "by": who,
           "said": "; ".join(said) + (f", from {since} on" if since else "")}
    raw = {"contract_version": 2, "pipeline_id": "x", "sources": [changed(decl, out)], "destination": {"table": "x"}}
    bad = [e for e in validate_contract(raw) if e.startswith("sources[0]")]
    if bad:
        raise ValueError("this cannot be written down: " + "; ".join(b.split(":", 1)[-1].strip() for b in bad[:2]))
    return out


def _the_same_days(was: dict, now: dict) -> bool:
    """Does the answer leave every file in its place (only the words, or what is said of them, are new)?"""
    new = now.get("schedule")
    return bool(new) and "path_pattern" not in now and all(was.get(k) == new.get(k) for k in ("cadence", "weekday"))


def _comes(decl: dict, form: dict, files: list | None) -> tuple | None:
    """(the schedule, the path pattern when it has to change, the same in a sentence) of what the owner says about how often
    the source comes: chosen from the list, or in their words, which are kept as they are. None when nothing was said."""
    cad, words = str(form.get("comes") or "").strip(), " ".join(str(form.get("comes_said") or "").split())
    if not cad and not words:
        return None
    was, pattern = decl.get("schedule") or {}, decl["path_pattern"]
    told = {"cadence": cad, "weekday": None} if cad else R.read(words)
    if told is None:
        raise ValueError(f"I cannot read from “{words}” how often it comes. Choose it from the list as well; your words are kept beside it")
    if told["cadence"] not in R.STATED:
        raise ValueError("choose from the list how often it comes")
    if words:
        told["said"] = words[:R.SAID_MAX]
        told["weekday"] = told["weekday"] or next((d for d in DAYS if d.lower() in words.lower()), None)
    path = None
    if not P.tokens_of(pattern) and told["cadence"] in P.SPAN:       # one file so far, and its name carries the year or the month
        name, kind, _ = P.coarse(P.relative(pattern))
        path = pattern = P.DATA_ROOT_VAR + "/" + name if kind else pattern
        path = path if kind else None
    if told["cadence"] == "weekly" and told["weekday"] is None and (d := str(form.get("weekday") or "")):
        told["weekday"] = DAYS[int(d)]
    days = shown_by(pattern, files)
    if told["cadence"] == "weekly" and told["weekday"] is None and len(days.get("weekdays") or []) == 1:
        told["weekday"] = days["weekdays"][0]
    if why := R.fits(told, days):
        raise ValueError(f"you said it comes {R.arrives(told['cadence'], told['weekday'])}, but {why}")
    new = R.schedule(told, pattern, was)
    if new == was and not path:
        return None
    return new, path, f"it comes {R.arrives(told['cadence'], told['weekday'])}" + (f" (“{told['said']}”)" if told.get("said") else "")


def shown_by(pattern: str, files: list | None) -> dict:
    """What the dates in the names of a source's files show of its rhythm (setup/survey.py)."""
    from ..profiling.profile import _periods
    from ..setup.survey import _days
    if not P.tokens_of(pattern):
        return {"granularity": None, "files": 0}
    rx = P.compile_pattern(pattern)
    pers = {f: per for f in files or [] if (per := P.parse(pattern, f, rx)) is not None}
    if not pers:
        return {"granularity": R._named(pattern), "files": 0}
    return _days(None, _periods(sorted(pers), pers))


def _word(decl: dict, col: str, word: str, means: str) -> tuple:
    """({column: {word: what it is}}, the same in a sentence)."""
    from ..detection.config import load_config
    kind = (decl.get("expected_schema") or {}).get(col)
    if kind is None:
        raise ValueError("choose the column from the list")
    if means not in ("value", "none"):
        raise ValueError("say whether the word is a value or means that there is none")
    if means == "value" and kind != "string":
        raise ValueError(f"the column {col} holds {'numbers' if kind in ('int64', 'float64') else 'dates' if kind.startswith('date') else 'yes or no'}, "
                         f"and “{word}” cannot be one. If the column is text, say so under “Something is wrong with this table”")
    empty = {*load_config(workspace=False)["nulls"]["null_tokens"], *(str(x).strip() for x in (decl.get("missing_values") or {}).get(col) or [])} \
        - {str(x).strip() for x in (decl.get("read_as_values") or {}).get(col) or []}
    if (word in empty) == (means == "none"):
        raise ValueError(f"“{word}” in {col} is read as {'“no value”' if means == 'none' else 'a value'} already")
    return {col: {word: means}}, f"“{word}” in {col} is a value" if means == "value" else f"“{word}” in {col} means that there is no value"


def _with_words(out: dict, words: dict) -> None:
    from ..detection.config import load_config
    usual = set(load_config(workspace=False)["nulls"]["null_tokens"])
    for col, said in words.items():
        for word, means in said.items():
            for key, on in (("missing_values", means == "none" and word not in usual), ("read_as_values", means == "value" and word in usual)):
                have = [x for x in (out.get(key) or {}).get(col) or [] if str(x).strip() != word] + ([word] if on else [])
                rest = {**(out.get(key) or {}), col: have}
                rest = {c: v for c, v in rest.items() if v}
                out.pop(key, None)
                if rest:
                    out[key] = rest


def changed(decl: dict, a: dict) -> dict:
    """The declaration as the owner says it is. With ``since``, what was so before stays true for the files until then."""
    out, now = json.loads(json.dumps(decl, default=str)), dict(a["set"])
    sch = dict(out.get("schedule") or {})
    if a.get("since"):
        new = now.get("schedule") or {}
        was = {k: v for k, v in (("path_pattern", out["path_pattern"] if "path_pattern" in now else None),
                                 ("weekday", sch.get("weekday") if "weekday" in now or (new and new.get("weekday") != sch.get("weekday")) else None),
                                 ("available_after_hours", sch.get("available_after_hours") if new and new.get("cadence") != sch.get("cadence") else None),
                                 ("cadence", sch.get("cadence") if new and new.get("cadence") != sch.get("cadence") else None)) if v is not None}
        until = (dt.date.fromisoformat(a["since"]) - dt.timedelta(days=1)).isoformat()
        out["earlier"] = [*(out.get("earlier") or []), {"until": until, **was}]
    if "schedule" in now:
        out["schedule"] = sch = dict(now["schedule"])
    if "weekday" in now:
        out["schedule"] = {**sch, "weekday": now["weekday"]}
    out.update({k: now[k] for k in ("path_pattern", "time_zone") if k in now})
    _with_words(out, now.get("words") or {})
    return out


def files_for(settings, a: dict) -> list:
    """The files that belong nowhere now and get their place in this source by what the owner says."""
    from ..detection.manifest import compile_source, load_manifests
    specs = {s.source_id: s for m in load_manifests(settings.contracts_dir, settings.detection_config()) for s in m.sources}
    loose = [p.rel for p in LEDGER.places(specs, settings.data_root, settings.restricted_files, getattr(settings, "workspace_root", None))
             if p.kind == LEDGER.UNPLACED]
    spec = compile_source(changed(declaration(settings.contracts_dir, a["source"])[1], a))
    return [r for r in loose if P.place(spec, r)[1] == ""]


def stage(settings, case, a: dict) -> dict:
    """Stands where the agent session stands in the heal."""
    out = case.staging / "agent_out"
    out.mkdir(parents=True, exist_ok=True)
    path, decl = declaration(case.staging / Path(case.contract_rel).parent, a["source"])
    SH.redeclare(path, a["source"], changed(decl, a))
    (out / "diagnosis.md").write_text(
        f"{a['by']} says about this source: {a['said']}.\n\nThis is written into what is expected of it. No agent was involved.\n")
    (out / "decision.json").write_text(json.dumps(
        {"decision": "FIX", "root_cause": f"{a['by']} says: {a['said']}", "attempts": 1,
         "files_changed": [path.relative_to(case.staging).as_posix()]}, ensure_ascii=False))
    return {"ok": True, "error": None}


def claims(a: dict | None) -> bool:
    """Does what the owner said change what the tables hold (and not only which file belongs where)?"""
    return bool(a) and bool({"time_zone", "words"} & set(a["set"]))


def claim_of(a: dict, before_db, after_db, table: str, ignore=()) -> dict | None:
    """What this answer may change in a table: the columns named by it, and no other."""
    if "words" not in a["set"]:
        return moments_only(before_db, after_db, table, ignore)
    from . import triage as T
    b, n = T.table_rows(before_db, table, ignore), T.table_rows(after_db, table, ignore)
    if b is None or n is None:
        return None
    said = [(w, means) for ws in a["set"]["words"].values() for w, means in ws.items()]
    out = []
    for w, means in said:                            # a column holds the word after the answer, or held it before
        cols, rows = n if means == "value" else b
        for i, c in enumerate(cols):
            if c not in out and c in b[0] and c in n[0] and any(isinstance(r[i], str) and r[i].strip() == w for r in rows):
                out.append(c)
    return {"columns_added": [], "columns_changed": out}


def moments_only(before_db, after_db, table: str, ignore=()) -> dict | None:
    """What a zone that is said may change in a table: the columns that hold a date or a time, and no other."""
    from . import triage as T
    a, b = T.table_rows(before_db, table, ignore), T.table_rows(after_db, table, ignore)
    if a is None or b is None:
        return None
    out = []
    for i, c in enumerate(a[0]):
        if c in b[0]:
            vals = [str(r[i]) for r in a[1] if r[i] is not None][:500]
            if vals and all(MO._iso(v) for v in vals):
                out.append(c)
    return {"columns_added": [], "columns_changed": out}
