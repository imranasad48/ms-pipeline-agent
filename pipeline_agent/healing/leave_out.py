"""Leaving out named rows of one file (brief X9, E2).

A person looks at a finding and says: these rows of this file are not to be loaded (a delivery that holds the
same record twice, with other figures: only a person knows which of the two is right). It goes the way every
change goes: a rule that names the file, the rows and a mark of what each held is staged in the contract of
EVERY table that reads the source, the change is tried on the data (healing/triage.py ``containment_proof``:
exactly these rows are set aside and every other row of the table is as before), and a person approves it.

No agent is involved. The rows are kept with the reason and shown with their count wherever rows set aside are
shown; "these rows are real" takes the rule out again. A file delivered anew, with other rows in those places,
is loaded whole: the marks no longer fit.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

from ..contracts import rowrules as RR
from ..contracts import shared as SH
from ..runtime.quarantine import known_as, mark
from .policy_rule import with_rules

SHOWN = 30                                  # rows offered to tick on the page (more can be typed)
READ_MAX = 50 * 1024 * 1024                 # a page does not read a larger file only to show its rows


def numbers(text) -> list:
    """The row numbers in "3, 7-9" (the first row of the file is 1). ValueError in plain words."""
    out = []
    for part in re.split(r"[,;\s]+", re.sub(r"\s*[-–]\s*", "-", str(text or "").strip())):
        if not part:
            continue
        m = re.fullmatch(r"(\d+)(?:-(\d+))?", part)
        if not m:
            raise ValueError(f"“{part}” is not a row number (write for example 3, 7-9)")
        a, b = int(m.group(1)), int(m.group(2) or m.group(1))
        if a < 1 or b < a:
            raise ValueError(f"“{part}” is not a row number: the first row of the file is 1")
        if b - a > 100_000:
            raise ValueError(f"“{part}” names too many rows for a person to have looked at")
        out += range(a, b + 1)
    return sorted(set(out))


def records(contracts: Path, pipeline_id: str, source_id: str, data_root: Path, rel: str, known: bool = False) -> list:
    """The rows of one file, as the loads read them (``known``: under the names the contract declares, which are the
    names a finding's rule uses)."""
    from ..detection.manifest import load_manifest
    from ..runtime.sources import null_tokens, parse_file
    spec = next((s for s in load_manifest(Path(contracts) / f"{pipeline_id}.yaml").sources if s.source_id == source_id), None)
    if spec is None:
        raise ValueError(f"{pipeline_id} does not read {source_id}")
    got = parse_file(spec, Path(data_root), rel, None, null_tokens())
    if got.status not in ("ok", "truncated"):
        raise ValueError(f"{Path(rel).name} cannot be read as it is")
    return list((known_as(got, spec) if known else got.records) or [])


def selected(inc: dict, recs: list) -> list:
    """The numbers of the rows the finding is about; of a repeat, every one of the rows that share it."""
    from .triage import rule_of
    rule = rule_of(inc)
    if rule is None or rule["rule"] not in RR.ROW_RULES:
        return []
    if rule["rule"] == "repeat":
        by: dict = {}
        for i, r in enumerate(recs):
            k = RR._ident(rule, r)
            if k is not None:
                by.setdefault(k, []).append(i + 1)
        return [n for same in by.values() if len(same) > 1 for n in same]
    try:
        return [i + 1 for i in sorted(RR.select(rule, recs))]
    except (KeyError, ValueError):
        return []


def files_of(inc: dict) -> list:
    return list(dict.fromkeys(f.split("#", 1)[0] for f in json.loads(inc.get("affected_files_json") or "[]")))


def chosen(settings, inc: dict | None, file: str, rows, note: str, decided: dict) -> dict:
    """What a person asked for, checked: {"file", "rows", "same", "of", "note", "by", "said"}. ValueError says what
    is not right with it; nothing is started then."""
    if inc is None:
        raise KeyError("incident")
    names = files_of(inc)
    hit = [f for f in names if f == file or Path(f).name == file] if file else names
    if len(hit) != 1:
        raise ValueError("say which file the rows are in: " + ", ".join(Path(f).name for f in names) if len(names) > 1 or file
                         else "this finding names no file")
    ns = numbers(rows)
    if not ns:
        raise ValueError("say which rows: tick them, or write their numbers (for example 3, 7-9)")
    recs = records(settings.live_path(f"contracts/{inc['pipeline_id']}.yaml").parent, inc["pipeline_id"], inc["source_id"],
                   settings.data_root, hit[0])
    if ns[-1] > len(recs):
        raise ValueError(f"{Path(hit[0]).name} has {len(recs):,} rows: there is no row {ns[-1]:,}")
    if len(ns) == len(recs):
        raise ValueError(f"these are all rows of {Path(hit[0]).name}: a whole file is not left out this way")
    text = ", ".join(str(n) for n in ns[:20]) + (" and more" if len(ns) > 20 else "")
    return {"file": hit[0], "rows": ns, "same": [mark(recs[n - 1]) for n in ns], "of": len(recs),
            "note": " ".join((note or "").split()), "by": decided.get("decided_by", "unknown"),
            "said": f"leave out row{'' if len(ns) == 1 else 's'} {text} of {Path(hit[0]).name}"}


def rule_for(source_id: str, asked: dict, taken: set) -> dict:
    n = 1
    while f"left_out_{n}" in taken:
        n += 1
    share = len(asked["rows"]) / asked["of"]
    return {"id": f"left_out_{n}", "source": source_id, "rule": "named", "file": asked["file"], "rows": asked["rows"],
            "same": asked["same"], "max_fraction": min(0.999999, round(share + 1e-6, 6)),
            "description": f"left out by {asked['by']}" + (f": {asked['note']}" if asked["note"] else "")}


def stage_named(settings, case, asked: dict) -> dict:
    """Stands where the agent session stands in the heal: the rule in the staged contract of every table that
    reads the source, and the decision (CONTAIN)."""
    out = case.staging / "agent_out"
    out.mkdir(parents=True, exist_ok=True)
    case.left_out = {k: asked[k] for k in ("file", "rows", "same")}
    sid, paths = case.incident["source_id"], [case.staging / f"contracts/{p}.yaml" for p in (case.pipeline_id, *case.others)]
    taken = {r.get("id") for p in paths for r in (yaml.safe_load(p.read_text()) or {}).get("quarantine") or []}
    rule = rule_for(sid, asked, taken)
    entry = f"{asked['by']} chose to {asked['said']} (rule {rule['id']})" + (f": {asked['note']}" if asked["note"] else "")
    for p in paths:
        p.write_text(with_rules(p.read_text(), [rule], entry))
    recs = [json.dumps({k: v for k, v in r.items() if v is not None}, ensure_ascii=False, default=str)
            for r in _rows(settings, case, sid, asked)]
    n = len(asked["rows"])
    (out / "diagnosis.md").write_text(
        f"{asked['by']} chose to {asked['said']}" + (f" ({asked['note']})" if asked["note"] else "") + ".\n\n"
        f"{n} of the {asked['of']:,} rows of the file {'is' if n == 1 else 'are'} left out of every table that reads this source, "
        "and kept with the reason. Everything else loads as before.\n\n"
        + "".join(f"- row {i}: `{r}`\n" for i, r in zip(asked["rows"], recs[:SHOWN]))
        + (f"- and {n - SHOWN} more\n" if n > SHOWN else "")
        + "\nNo agent was involved. While rows are left out, the tables of this source are built whole at every load.\n")
    (out / "decision.json").write_text(json.dumps(
        {"decision": "CONTAIN", "root_cause": f"a person chose to {asked['said']}", "attempts": 1,
         "warnings": ["While rows are left out, the tables that read this source are built whole at every load, not only from the "
                      "new rows. If the same file is delivered again with other content in these rows, it is loaded whole."],
         "files_changed": [f"contracts/{p.name}" for p in paths]}, ensure_ascii=False))
    return {"ok": True, "error": None}


def _rows(settings, case, sid: str, asked: dict) -> list:
    recs = records((case.staging / "contracts"), case.pipeline_id, sid, settings.data_root, asked["file"])
    return [recs[n - 1] for n in asked["rows"]]


def what_is_left(settings, case) -> dict:
    """What the findings still select in the file once the named rows are gone: {"ok", "rows", "stays": [{source_id,
    check_id, "left", "why"}]}. It is said with its count, and the finding stays open for it."""
    from .triage import rule_of
    gone, stays = set(case.left_out["rows"]), []
    for inc in case.targets or [case.incident]:
        n = 0
        for rel in files_of(inc):
            if not (case.scoped_root / rel).exists():
                continue
            recs = records(case.staging / "contracts", case.pipeline_id, inc["source_id"], case.scoped_root, rel, known=True)
            if rel == case.left_out["file"]:
                recs = [r for i, r in enumerate(recs) if i + 1 not in gone]
            rule = rule_of(inc)
            if rule is None or rule["rule"] not in RR.ROW_RULES:
                continue
            try:
                n += len(RR.select(rule, recs))
            except (KeyError, ValueError):
                n += 0
        if n:
            stays.append({"source_id": inc["source_id"], "check_id": inc["check_id"], "left": n,
                          "why": f"{n:,} other row(s) of what was found are not among the rows that were left out: they load as "
                                 "delivered, and this stays open for them"})
    return {"ok": True, "rows": len(gone), "stays": stays}


def offer(contracts: Path, data_root, inc: dict, restricted=()) -> dict | None:
    """What the finding's page offers to tick: {"file", "files", "of", "rows": [(number, record)], "more"}. None when no
    file of it can be shown."""
    import fnmatch
    names = [f for f in files_of(inc) if not any(fnmatch.fnmatch(Path(f).name, p) or fnmatch.fnmatch(f, p) for p in restricted)]
    for rel in names if data_root else []:
        p = Path(data_root) / rel
        try:
            if p.stat().st_size > READ_MAX:
                return {"file": rel, "files": names, "of": None, "rows": [], "more": 0}
            recs = records(contracts, inc["pipeline_id"], inc["source_id"], data_root, rel)
        except Exception:                                     # noqa: BLE001  (a file that cannot be read has no rows to tick)
            continue
        mine = selected(inc, records(contracts, inc["pipeline_id"], inc["source_id"], data_root, rel, known=True))
        if mine or rel == names[-1]:
            return {"file": rel, "files": names, "of": len(recs), "rows": [(n, recs[n - 1]) for n in mine[:SHOWN]],
                    "more": max(0, len(mine) - SHOWN)}
    return None
