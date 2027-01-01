"""The rules about values that nobody stated (brief AC2, stage 4).

The agent that builds a table also writes its checks. Some follow from what the table is: one row for each record, the
columns that were asked for, totals equal to those of the source. Others are what it BELIEVES about the business: how long
a thing lasts at most, which words a column may hold. Such a rule is an assumption. It is listed for the owner with what it
makes of the data there is, a breach of it is told, and the rows are loaded. Only a rule the owner stated or confirmed may
stop a load.

A rule is assumed when its type limits values (``range``, ``accepted_values``, a ``format`` by a pattern), or its author says
so (``assumed: true``, for a check written by hand), unless the contract entry holds

    stated     the owner's words for it, which have to stand in what they wrote when the table was asked for (``brief``)
    confirmed  who confirmed it, and when

The answers are kept where the rule itself is, in the contract: every copy of it, every engine and the page of the table
read the same. Taking a rule away removes the entry."""
from __future__ import annotations

import datetime as dt
import json
import re
import shutil
from pathlib import Path

import yaml

LIMITS = ("range", "accepted_values")
FINDING, FAMILY = "result.assumed_rule", "result"
NOBODY = "a rule that was assumed and that nobody has confirmed"          # in the words of every such result: known by it
KEYS = ("assumed", "stated", "confirmed")


def _plain(s) -> str:
    return " ".join(re.sub(r"[\"'“”‘’.,;:!]", " ", str(s or "")).lower().split())


def is_assumed(check: dict, brief: str = "") -> bool:
    if check.get("confirmed"):
        return False
    words = _plain(check.get("stated"))
    if len(words.split()) >= 2 and words in _plain(brief):
        return False
    typ = check.get("type")
    return typ in LIMITS or (typ == "format" and (check.get("params") or {}).get("kind") == "regex") or \
        (typ == "custom" and check.get("assumed") is True)


def rules(raw: dict | None) -> dict:
    """{check id: its entry} of the assumed rules of one contract."""
    brief = (raw or {}).get("brief") or ""
    return {str(c["id"]): c for c in (raw or {}).get("validation_checks") or [] if isinstance(c, dict) and c.get("id") and is_assumed(c, brief)}


def least(check: dict) -> bool:
    """Does it only say that a figure is not below nought or one?"""
    p = check.get("params") or {}
    lows = [p[k] for k in ("min", "min_exclusive") if k in p]
    return check.get("type") == "range" and not {"max", "max_exclusive"} & set(p) and bool(lows) and max(lows) <= 1


def says(check: dict, column=None) -> str:
    """The rule in plain words, from what it checks and not from what its author wrote beside it."""
    p = check.get("params") or {}
    col = column(p.get("column")) if column and p.get("column") else str(p.get("column") or "")
    num = lambda x: f"{x:,}" if isinstance(x, int) or float(x) != int(x) else f"{int(x):,}"        # noqa: E731
    if check.get("type") == "range":
        low = f"at least {num(p['min'])}" if "min" in p else f"more than {num(p['min_exclusive'])}" if "min_exclusive" in p else ""
        high = f"at most {num(p['max'])}" if "max" in p else f"less than {num(p['max_exclusive'])}" if "max_exclusive" in p else ""
        return f"{col} is {' and '.join(x for x in (low, high) if x)}"
    if check.get("type") == "accepted_values":
        v = [str(x) for x in p.get("values") or []]
        return f"{col} is one of: {', '.join(v[:12])}" + (f" and {len(v) - 12} more" if len(v) > 12 else "")
    return str(check.get("description") or check.get("id") or "").strip().rstrip(".") + (f" ({col})" if col else "")


def told(check) -> bool:
    """Is this failed result (a record or a CheckResult) a breach that is told and stops nothing?"""
    get = check.get if isinstance(check, dict) else lambda k, d=None: getattr(check, k, d)
    return not get("passed") and NOBODY in str(get("message") or "")


def told_keys(checks: list) -> set:
    return {f"validate:{c.get('check_id')}" for c in checks or [] if told(c)}


def mark(results: list, raw: dict) -> list:
    """The failed results of assumed rules, each with the words that say so. They stop no load."""
    from .dashboard.ui.words import count
    open_, out = rules(raw), []
    for r in results:
        if not r.passed and r.id in open_ and not str(r.message).startswith("could not run") and r.failing_rows:
            r.message = f"{count(r.failing_rows, 'row')} {'breaks' if r.failing_rows == 1 else 'break'} {NOBODY}. They are loaded"
            out.append(r)
    return out


def as_before(before: dict, after: dict, was: list, now: list, about=()) -> None:
    """What broke such a rule before a change and still does is not what the change is judged by, unless it is about
    that rule (``about``: check ids). ``before`` and ``after`` are changed in place."""
    for k in told_keys(was) & told_keys(now):
        if k.partition(":")[2] not in about and before.get(k) == after.get(k) == "fail":
            before.pop(k), after.pop(k)


def standing(warehouse, pid: str, raw: dict) -> list:
    """Every assumed rule of a table with what it makes of the data that is loaded now:
    [{id, check, rows, of, sample, known}], those that are broken first, then those with a real limit."""
    from .runtime import metadata as M
    run = M.latest_done(warehouse, pid) or {}
    last = {c["check_id"]: c for c in run.get("checks") or []}
    out = []
    for cid, c in rules(raw).items():
        r = last.get(cid)
        broke = r is not None and not r["passed"] and not str(r.get("message") or "").startswith("could not run")
        out.append({"id": cid, "check": c, "known": r is not None and (broke or bool(r["passed"])), "rows": int((r or {}).get("failing_rows") or 0) if broke else 0,
                    "of": int((r or {}).get("rows_checked") or 0), "sample": (r or {}).get("sample") or [] if broke else []})
    return sorted(out, key=lambda x: (not x["rows"], least(x["check"]), x["id"]))


def findings(warehouse, pid: str, table: str, raw: dict, cfg: dict, fine=()) -> list:
    """The assumed rules the loaded rows break: one finding for each. ``fine``: what was answered (normal.py)."""
    from .detection import kinds as KD
    from .detection.config import resolve_severity
    out = []
    for x in standing(warehouse, pid, raw):
        if not x["rows"]:
            continue
        check = f"{FINDING}:{x['id']}"
        col = str((x["check"].get("params") or {}).get("column") or "")
        vals = [s.get(col) for s in x["sample"] if isinstance(s, dict) and s.get(col) is not None] if col else []
        f = {"source_id": f"warehouse.{table}", "check_id": check, "family": FAMILY, "severity": resolve_severity(cfg, FINDING),
             "expected": {"rule": says(x["check"]), "column": col},
             "observed": {"rows": x["rows"], "of": x["of"], "examples": vals[:5], "per_file": {table: {"rows": x["rows"], "at": x["sample"][:5]}}},
             "files": [table], "fingerprint": f"{check}:{json.dumps(x['check'].get('params') or {}, sort_keys=True, default=str)}:{x['rows']}"}
        if not KD.covered(f, [r["fine"] for r in fine if r["check_id"] == check]):
            out.append(f)
    return out


# ------------------------------------------------------------------ the owner's answer
RIGHT, GONE = "right", "gone"


def _written(raw: dict, entry: str) -> str:
    return yaml.safe_dump({**raw, "version": int(raw.get("version") or 1) + 1, "change_log": [*(raw.get("change_log") or []), entry]},
                          sort_keys=False, allow_unicode=True, width=120)


def confirm_in(path: Path, ids, by: str) -> list:
    """Write into one contract file that these of its rules are confirmed (they were shown and approved). The version stays:
    it is part of the change that was approved. The ids it concerned."""
    path = Path(path)
    raw = yaml.safe_load(path.read_text()) or {}
    hit = [c for c in raw.get("validation_checks") or [] if str(c.get("id")) in set(ids) and is_assumed(c, raw.get("brief") or "")]
    for c in hit:
        c["confirmed"] = by
    if hit:
        path.write_text(yaml.safe_dump(raw, sort_keys=False, allow_unicode=True, width=120))
    return [str(c["id"]) for c in hit]


def answer(settings, pid: str, cid: str, what: str, decided: dict) -> dict:
    """The owner says that an assumed rule is right (from the next load on it may stop one), or takes it away. The contract
    is changed and kept like every change of it, with the files it replaces beside the record."""
    from .contracts.schema import validate_contract
    from .contracts import shared as SH
    from .generation import job as G
    if what not in (RIGHT, GONE):
        raise SystemExit("say that the rule is right, or take it away")
    live = settings.live_path(f"contracts/{pid}.yaml")
    if not re.fullmatch(r"[A-Za-z0-9_]+", pid) or not live.is_file():
        raise SystemExit("there is no such table")
    raw = yaml.safe_load(live.read_text()) or {}
    check = rules(raw).get(str(cid))
    if check is None:
        raise SystemExit("this rule is not waiting for an answer any more: it was confirmed, changed or taken away")
    who, at = decided.get("decided_by", "unknown"), dt.datetime.now()
    words = says(check)
    if what == RIGHT:
        new = {**raw, "validation_checks": [{**c, "confirmed": f"{who}, {at:%Y-%m-%d}"} if c is check else c for c in raw["validation_checks"]]}
        line = f"decided by {who}: the rule “{words}” is right; a load that breaks it stops"
    else:
        left = [c for c in raw["validation_checks"] if c is not check]
        if not left:
            raise SystemExit("it is the only check of this table, and a table needs one. Say under “Something is wrong with this table” what should be checked instead")
        new = {**raw, "validation_checks": left}
        line = f"decided by {who}: the rule “{words}” is taken away"
    root = live.parent.parent
    rec = settings.proposals_dir / "_rules" / f"{pid}-{cid}-{at:%Y%m%d%H%M%S}"
    st = rec / "staging"
    shutil.copytree(root / "pipelines" / pid, st / "pipelines" / pid, ignore=shutil.ignore_patterns("__pycache__"))
    (st / "contracts").mkdir(parents=True)
    (st / "contracts" / f"{pid}.yaml").write_text(_written(new, line))
    SH.copy_into(live.parent, st / "contracts")
    if what == GONE and check.get("type") == "custom":
        (st / "pipelines" / pid / "tests" / f"{cid}.sql").unlink(missing_ok=True)
    bad = validate_contract(SH.load(st / "contracts" / f"{pid}.yaml"))
    doc = {"pipeline_id": pid, "check": cid, "rule": words, "answer": what, **decided, "ok": not bad, "errors": bad[:5]}
    (rec / "decision.json").write_text(json.dumps(doc, indent=1, default=str))
    if bad:
        raise SystemExit("the contract would not be valid, so nothing was changed: " + "; ".join(bad[:3]))
    G.install(rec, root, pid)
    if what == GONE and settings.workspace_root:             # its notes may speak of it
        from .generation import notes as NT
        NT.approved(Path(settings.workspace_root) / "state" / "jobs", settings.workspace_root, pid, None, f"The rule “{words}” was taken away.")
    return doc


def listed(warehouse, pid: str, raw: dict, column=None) -> list:
    """The assumed rules as they are kept with a build and shown at its end: [{id, words, rows, of, examples, least}]."""
    out = []
    for x in standing(warehouse, pid, raw):
        col = str((x["check"].get("params") or {}).get("column") or "")
        out.append({"id": x["id"], "words": says(x["check"], column), "rows": x["rows"], "of": x["of"], "known": x["known"], "least": least(x["check"]),
                    "examples": [str(s[col]) for s in x["sample"] if isinstance(s, dict) and s.get(col) is not None][:3] if col else []})
    return out


def does(x: dict) -> str:
    """What one rule of ``listed`` makes of the data that is loaded."""
    from .dashboard.ui.words import count
    if not x["known"]:
        return "not checked yet"
    if not x["rows"]:
        return "no row breaks it" if not x["of"] else f"none of {count(x['of'], 'row')} {'breaks' if x['of'] == 1 else 'break'} it"
    return f"{x['rows']:,} of {count(x['of'], 'row')} {'breaks' if x['rows'] == 1 else 'break'} it" + (f", for example {', '.join(x['examples'])}" if x["examples"] else "")


# ------------------------------------------------------------------ at the build: a limit written by hand says what it is
_NUMBER = re.compile(r"(?:[<>]=?|\bbetween)\s*-?\s*(\d+(?:\.\d+)?)|(?<![\w.])(\d+(?:\.\d+)?)\s*[<>]=?(?!>)", re.I)
_TEXTS = re.compile(r"\b(?:not\s+)?in\s*\(\s*'", re.I)


def limits_in(sql: str) -> bool:
    """Does a check written by hand hold the table against a number or a list of words of its own? It reads only the
    finished table, and compares with a number of two or more (a difference of less is how two figures are held equal)."""
    text = re.sub(r"--[^\n]*|/\*.*?\*/", " ", str(sql or ""), flags=re.S)
    if "cleaned_" in text:
        return False
    text = re.sub(r"\{\{\s*pa_(?:div|type|days_between)\b.*?\}\}\s*(?:[<>]=?\s*\d+)?", " 0 ", text, flags=re.S)
    return bool(_TEXTS.search(text)) or any(float(a or b) >= 2 for a, b in _NUMBER.findall(text))


def unsaid(raw: dict, folder: Path) -> list:
    """What a newly built table has to say of its own checks: one that holds its figures against a number or a list must
    state whether that limit is its own assumption."""
    out = []
    for c in (raw or {}).get("validation_checks") or []:
        if c.get("type") != "custom" or isinstance(c.get("assumed"), bool) or c.get("stated"):
            continue
        p = Path(folder) / "tests" / f"{c.get('id')}.sql"
        if p.is_file() and limits_in(p.read_text()):
            out.append(f"the custom check {c.get('id')!r} holds the table against a limit: say `assumed: true` in its entry when nobody "
                       "stated that limit, or `assumed: false` when it follows from how the table is worked out")
    return out
