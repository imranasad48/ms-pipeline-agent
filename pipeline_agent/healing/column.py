"""A new column, "ignore it": the column is recorded in the contract as known and not loaded.

That is a contract change made by a person's own explicit decision, and it goes the way every
contract change goes (compare healing/release.py):

  1. the contract with the column under ``ignored_columns`` is staged beside the unchanged pipeline
     module (version + 1, a change_log entry naming the person);
  2. the staged pipeline is validated against the live workspace and the full data root. The
     pipeline module is unchanged, so the table it builds is the table it built before;
  3. it is installed (the previous files are kept in the record's backup/), and the incident is
     closed as that person's decision. Detection does not raise the column again.

"Load it" changes pipeline code, so it is the agent's work and ends in a proposal a person approves
(lifecycle.py: load_column).
"""
from __future__ import annotations

import datetime as dt
import json
import re
import shutil

import yaml

from .settings import Settings


def with_ignored(text: str, source_id: str, column, entry: str) -> str:
    """The contract text with `column` (one, or a list of them) of `source_id` under ignored_columns, its version
    raised and `entry` appended to its change_log. Edited as text where the result reads back as exactly that;
    else written anew."""
    old = yaml.safe_load(text)
    want = json.loads(json.dumps(old, default=str))
    ign = {k: list(v) for k, v in (old.get("ignored_columns") or {}).items()}
    had, columns = ign.get(source_id, []), [column] if isinstance(column, str) else list(column)
    ign[source_id] = [*had, *(c for c in columns if c not in had)]
    want["ignored_columns"] = ign
    want["version"] = int(old.get("version") or 1) + 1
    want["change_log"] = [*(old.get("change_log") or []), entry]
    try:
        out, section, log_end, log_indent = [], None, None, "- "
        for ln in text.split("\n"):
            if ln and ln[:1] not in " \t#-":
                section = ln.split(":", 1)[0]
            if section == "ignored_columns":
                continue                                  # written anew below
            if re.match(r"^version\s*:\s*\d+\s*$", ln):
                ln = f"version: {want['version']}"
            out.append(ln)
            item = re.match(r"^(\s*-\s+)", ln)
            if item and section == "change_log":
                log_end, log_indent = len(out), item.group(1)
        if log_end is None and "change_log" in old:
            raise ValueError("a change_log that is not a block list")
        if log_end is not None:
            out.insert(log_end, log_indent + json.dumps(entry))
        while out and not out[-1].strip():
            out.pop()
        out += ["ignored_columns:", *[f"  {k}: {json.dumps(v)}" for k, v in ign.items()]]
        out += ["change_log:", "- " + json.dumps(entry)] if log_end is None else []
        out.append("")
        new = "\n".join(out)
        if json.loads(json.dumps(yaml.safe_load(new), default=str)) == want:
            return new
    except (ValueError, yaml.YAMLError, re.error):
        pass
    return yaml.safe_dump(want, sort_keys=False, allow_unicode=True, width=120)


def ignore_case(settings: Settings, lifecycle, case_id: str, decided: dict) -> dict:
    """The new columns of one case, all of them ignored by one decision: one trial and one record for each source
    (module doc). {"columns": [..], "pipeline_ids": [..], "incident_ids": [..]}."""
    groups = lifecycle.new_columns_of(case_id)
    if not groups:
        raise SystemExit("this case has no new column that waits for a decision")
    out = {"columns": [], "pipeline_ids": [], "incident_ids": []}
    for ids in groups:
        doc = ignore(settings, lifecycle, ids[0], decided, also=ids[1:])
        out["columns"] += doc["columns"]
        out["pipeline_ids"].append(doc["pipeline_id"])
        out["incident_ids"] += ids
    return out


def ignore(settings: Settings, lifecycle, incident_id: str, decided: dict, also=()) -> dict:
    """Record the new column of one incident as known and ignored (module doc). ``also``: other incidents about
    new columns of the same source, answered by the same decision. Raises SystemExit
    with the reason when it cannot be done; nothing is changed then."""
    from ..contracts import shared as SH
    from ..generation import job as G
    from ..generation.validate import validate_staged
    try:
        inc, col = lifecycle.new_column(incident_id)
        every = {incident_id: col, **{i: lifecycle.new_column(i)[1] for i in also}}
    except KeyError:
        raise SystemExit(f"unknown incident {incident_id}") from None
    except ValueError as ex:
        raise SystemExit(str(ex)) from None
    pid, sid = inc["pipeline_id"], inc["source_id"]
    live = settings.live_path(f"contracts/{pid}.yaml")
    raw = SH.load(live) or {}
    src = next((s for s in raw.get("sources") or [] if s.get("id") == sid), None)
    if src is None:
        raise SystemExit(f"the contract of {pid} has no source {sid}")
    if loaded := [c for c in every.values() if c in (src.get("expected_schema") or {})]:
        raise SystemExit(f"the contract of {pid} already loads the column {', '.join(loaded)}")
    who, said = decided.get("decided_by", "unknown"), {"incident_id": incident_id, "pipeline_id": pid, "source_id": sid, "column": col,
                                                       "columns": list(every.values())}
    had = (raw.get("ignored_columns") or {}).get(sid) or []
    cols = [c for c in every.values() if c not in had]
    if not cols:                                                           # already recorded: only close
        for i in every:
            lifecycle.column_ignored(i, decided, "it was already recorded in the contract")
        return {**said, **decided, "ok": True}
    named = f"column {cols[0]}" if len(cols) == 1 else f"{len(cols)} columns {', '.join(cols)}"
    stamp = dt.datetime.now().strftime("%Y%m%d%H%M%S")
    rec = settings.proposals_dir / "_columns" / f"{incident_id}-{stamp}"
    st = rec / "staging"
    ws_root = live.parent.parent
    shutil.copytree(ws_root / "pipelines" / pid, st / "pipelines" / pid, ignore=shutil.ignore_patterns("__pycache__"))
    (st / "contracts").mkdir(parents=True)
    line = (f"decided by {who}: the {named} that source {sid} now delivers {'is' if len(cols) == 1 else 'are'} known and not loaded "
            f"(incident {incident_id}{f' and {len(also)} more' if also else ''})")
    (st / "contracts" / f"{pid}.yaml").write_text(with_ignored(live.read_text(), sid, cols, line))
    SH.copy_into(live.parent, st / "contracts")
    from .checks import clean_trials, trial
    rep = validate_staged(st, pid, live.parent, settings.data_root, settings.restricted_files,
                          warehouse=settings.warehouse_db, replacing=pid, python=settings.python,
                          trial=trial(settings, rec / "work", "load") if settings.workspace_root else None)
    if not rep.ok:                                    # what stops the table without this line too speaks not against it
        (st / "contracts" / f"{pid}.yaml").write_text(live.read_text())
        as_it_is = validate_staged(st, pid, live.parent, settings.data_root, settings.restricted_files,
                                   warehouse=settings.warehouse_db, replacing=pid, python=settings.python,
                                   trial=trial(settings, rec / "work", "as_it_is") if settings.workspace_root else None)
        (st / "contracts" / f"{pid}.yaml").write_text(with_ignored(live.read_text(), sid, cols, line))
        if rep.errors and set(rep.errors) <= set(as_it_is.errors):
            rep.warnings.append("the table does not load without this change either: " + "; ".join(rep.errors[:3]))
            rep.errors = []
    (rec / "validation.txt").write_text(rep.text())
    clean_trials(settings, rec.name)                  # the try is over: what it proved is in validation.txt
    doc = {**said, "incident_ids": list(every), **decided, "ok": rep.ok, "errors": rep.errors[:10]}
    (rec / "decision.json").write_text(json.dumps(doc, indent=1, default=str))
    others = lifecycle.readers(inc)[1:] if rep.ok else []      # one finding, one answer: for every table that reads it
    if others:
        from ..contracts.schema import validate_contract
        for other in others:
            p = live.parent / f"{other}.yaml"
            new = with_ignored(p.read_text(), sid, cols, line)
            (st / "contracts" / f"{other}.yaml").write_text(new)
            bad = validate_contract(SH.load(st / "contracts" / f"{other}.yaml"))
            if bad:
                rep.errors += [f"contracts/{other}.yaml: {b}" for b in bad[:3]]
        doc.update(ok=rep.ok, errors=rep.errors[:10], also=others)
        (rec / "decision.json").write_text(json.dumps(doc, indent=1, default=str))
    if not rep.ok:
        lifecycle.store.note(incident_id, f"ignoring the column was refused ({who}): the pipeline with the changed "
                             "contract does not pass: " + "; ".join(rep.errors[:2])[:300])
        raise SystemExit(f"the {'column' if len(cols) == 1 else 'columns'} could not be recorded as ignored: the pipeline with the changed contract does "
                         "not pass on the data, so nothing was changed:\n  " + "\n  ".join(rep.errors[:6]))
    G.install(rec, ws_root, pid)
    for other in others:                              # one line of the contract: nothing of the table changes
        G._atomic_copy(st / "contracts" / f"{other}.yaml", live.parent / f"{other}.yaml")
    for i in every:
        lifecycle.column_ignored(i, decided, f"recorded in the contract; record {rec.name}")
    return {**doc, "record": str(rec)}
