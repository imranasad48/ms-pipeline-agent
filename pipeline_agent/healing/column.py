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


def with_ignored(text: str, source_id: str, column: str, entry: str) -> str:
    """The contract text with `column` of `source_id` under ignored_columns, its version raised and
    `entry` appended to its change_log. Edited as text where the result reads back as exactly that;
    else written anew."""
    old = yaml.safe_load(text)
    want = json.loads(json.dumps(old, default=str))
    ign = {k: list(v) for k, v in (old.get("ignored_columns") or {}).items()}
    ign[source_id] = [*ign.get(source_id, []), column]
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


def ignore(settings: Settings, lifecycle, incident_id: str, decided: dict) -> dict:
    """Record the new column of one incident as known and ignored (module doc). Raises SystemExit
    with the reason when it cannot be done; nothing is changed then."""
    from ..contracts import shared as SH
    from ..generation import job as G
    from ..generation.validate import validate_staged
    try:
        inc, col = lifecycle.new_column(incident_id)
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
    if col in (src.get("expected_schema") or {}):
        raise SystemExit(f"the contract of {pid} already loads the column {col}")
    who = decided.get("decided_by", "unknown")
    if col in ((raw.get("ignored_columns") or {}).get(sid) or []):        # already recorded: only close
        lifecycle.column_ignored(incident_id, decided, "it was already recorded in the contract")
        return {"incident_id": incident_id, "pipeline_id": pid, "source_id": sid, "column": col, **decided, "ok": True}
    stamp = dt.datetime.now().strftime("%Y%m%d%H%M%S")
    rec = settings.proposals_dir / "_columns" / f"{incident_id}-{stamp}"
    st = rec / "staging"
    ws_root = live.parent.parent
    shutil.copytree(ws_root / "pipelines" / pid, st / "pipelines" / pid, ignore=shutil.ignore_patterns("__pycache__"))
    (st / "contracts").mkdir(parents=True)
    line = (f"decided by {who}: the column {col} that source {sid} now delivers is known and not loaded "
            f"(incident {incident_id})")
    (st / "contracts" / f"{pid}.yaml").write_text(with_ignored(live.read_text(), sid, col, line))
    SH.copy_into(live.parent, st / "contracts")
    from .checks import clean_trials, trial
    rep = validate_staged(st, pid, live.parent, settings.data_root, settings.restricted_files,
                          warehouse=settings.warehouse_db, replacing=pid, python=settings.python,
                          trial=trial(settings, rec / "work", "load") if settings.workspace_root else None)
    (rec / "validation.txt").write_text(rep.text())
    clean_trials(settings, rec.name)                  # the try is over: what it proved is in validation.txt
    doc = {"incident_id": incident_id, "pipeline_id": pid, "source_id": sid, "column": col, **decided,
           "ok": rep.ok, "errors": rep.errors[:10]}
    (rec / "decision.json").write_text(json.dumps(doc, indent=1, default=str))
    others = lifecycle.readers(inc)[1:] if rep.ok else []      # one finding, one answer: for every table that reads it
    if others:
        from ..contracts.schema import validate_contract
        for other in others:
            p = live.parent / f"{other}.yaml"
            new = with_ignored(p.read_text(), sid, col, line)
            (st / "contracts" / f"{other}.yaml").write_text(new)
            bad = validate_contract(SH.load(st / "contracts" / f"{other}.yaml"))
            if bad:
                rep.errors += [f"contracts/{other}.yaml: {b}" for b in bad[:3]]
        doc.update(ok=rep.ok, errors=rep.errors[:10], also=others)
        (rec / "decision.json").write_text(json.dumps(doc, indent=1, default=str))
    if not rep.ok:
        lifecycle.store.note(incident_id, f"ignoring the column was refused ({who}): the pipeline with the changed "
                             "contract does not pass: " + "; ".join(rep.errors[:2])[:300])
        raise SystemExit("the column could not be recorded as ignored: the pipeline with the changed contract does "
                         "not pass on the data, so nothing was changed:\n  " + "\n  ".join(rep.errors[:6]))
    G.install(rec, ws_root, pid)
    for other in others:                              # one line of the contract: nothing of the table changes
        G._atomic_copy(st / "contracts" / f"{other}.yaml", live.parent / f"{other}.yaml")
    lifecycle.column_ignored(incident_id, decided, f"recorded in the contract; record {rec.name}")
    return {**doc, "record": str(rec)}
