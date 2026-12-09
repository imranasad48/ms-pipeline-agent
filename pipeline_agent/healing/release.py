"""Releasing rows that were set aside pending confirmation: "these values are real".

A CONTAIN_PENDING proposal, once approved, leaves its incident open (`contained_pending`) until a
person decides. Confirming changes nothing but the incident. Releasing takes the rule the proposal
added out of the contract again, so the rows load. That is a contract change, made by the person's
own explicit decision, and it goes the way every contract change goes:

  1. the contract without the rule(s) is staged beside the unchanged pipeline module (version + 1,
     a change_log entry naming the person and their statement);
  2. the staged pipeline is validated against the live workspace and the full data root, with a
     runtime run of every declared check (generation/validate.py). If a check of the pipeline
     rejects the released values, nothing is installed, the rows stay set aside, the incident stays
     open, and the refusal says which check: the values cannot be released until that check is
     changed, which is a proposal of its own;
  3. it is installed (the previous files are kept in the release record's backup/), and the
     incident is resolved as `released`. The changed contract makes the pipeline's next run rebuild
     the table from every period, now with the rows.
"""
from __future__ import annotations

import datetime as dt
import json
import re
import shutil
from pathlib import Path

import yaml

from .settings import Settings


def added_rules(root: Path, contract_rel: str) -> list:
    """The ids of the quarantine rules a proposal added (staged contract against its original)."""
    def ids(p: Path) -> list:
        try:
            raw = yaml.safe_load(p.read_text()) or {}
        except (OSError, yaml.YAMLError):
            return []
        return [r.get("id") for r in raw.get("quarantine") or [] if isinstance(r, dict) and r.get("id")]
    before = set(ids(root / "originals" / contract_rel))
    return [i for i in ids(root / "staging" / contract_rel) if i not in before]


def without_rules(text: str, ids: list, entry: str) -> str:
    """The contract text without those quarantine rules, its version raised and `entry` appended to
    its change_log. Edited as text where the result reads back as exactly that; else written anew."""
    old = yaml.safe_load(text)
    want = json.loads(json.dumps(old, default=str))
    want["quarantine"] = [r for r in old.get("quarantine") or [] if not (isinstance(r, dict) and r.get("id") in ids)]
    if not want["quarantine"]:
        want.pop("quarantine")
    want["version"] = int(old.get("version") or 1) + 1
    want["change_log"] = [*(old.get("change_log") or []), entry]
    try:
        lines, out, in_q, in_log, log_end, log_indent = text.split("\n"), [], False, False, None, "- "
        for ln in lines:
            top = bool(ln) and ln[:1] not in " \t#-"
            if top:
                in_q, in_log = ln.startswith("quarantine:"), ln.startswith("change_log:")
                if in_q and "quarantine" not in want:
                    continue
            item = re.match(r"^(\s*-\s+)(.*)$", ln)
            if in_q and item:
                try:
                    doc = yaml.safe_load(item.group(2))
                except yaml.YAMLError:
                    doc = None
                if isinstance(doc, dict) and doc.get("id") in ids:
                    continue
            if re.match(r"^version\s*:\s*\d+\s*$", ln):
                ln = f"version: {want['version']}"
            out.append(ln)
            if in_log and item:
                log_end, log_indent = len(out), item.group(1)
        if log_end is None:
            raise ValueError("no change_log list to append to")
        out.insert(log_end, log_indent + json.dumps(entry))
        new = "\n".join(out)
        if json.loads(json.dumps(yaml.safe_load(new), default=str)) == want:
            return new
    except (ValueError, yaml.YAMLError, re.error):
        pass
    return yaml.safe_dump(want, sort_keys=False, allow_unicode=True, width=120)


def release(settings: Settings, lifecycle, incident_id: str, note: str, decided: dict) -> dict:
    """Release the rows of one incident that is contained pending confirmation (module doc).
    Raises SystemExit with the reason when it cannot be done; nothing is changed then."""
    from ..state import CONTAINED
    from .proposals import proposal_dir
    note = " ".join((note or "").split())
    if not note:
        raise SystemExit("releasing rows needs the person's statement of why the values are real (--note)")
    inc = lifecycle.store.incident(incident_id)
    if inc is None:
        raise SystemExit(f"unknown incident {incident_id}")
    if inc["status"] != CONTAINED:
        raise SystemExit(f"{incident_id} is {inc['status']}, not contained pending confirmation")
    prop = inc.get("proposal_id") or ""
    pid = inc["pipeline_id"]
    crel = f"contracts/{pid}.yaml"
    try:
        root = proposal_dir(settings, prop)
    except SystemExit:
        raise SystemExit(f"the record of proposal {prop or '?'} is gone: its rule cannot be identified") from None
    ids = added_rules(root, json.loads((root / "case.json").read_text()).get("contract_rel") or crel)
    live = settings.live_path(crel)
    present = {r.get("id") for r in (yaml.safe_load(live.read_text()) or {}).get("quarantine") or [] if isinstance(r, dict)}
    ids = [i for i in ids if i in present]
    if not ids:
        raise SystemExit(f"the contract of {pid} no longer holds a rule that proposal {prop} added")
    others = [i["incident_id"] for i in lifecycle.store.incidents("proposal_id=? AND status=? AND incident_id<>?",
                                                                  (prop, CONTAINED, incident_id))]
    return remove_rules(settings, lifecycle, pid, ids, note, decided, [incident_id, *others], prop)


def release_rule(settings: Settings, lifecycle, pipeline_id: str, rule_id: str, note: str, decided: dict) -> dict:
    """Release the rows one quarantine rule sets aside, whoever added the rule: a person says the
    values are real. The same contract change, validated the same way; an incident that waits for a
    confirmation of this rule is resolved as released."""
    from .. import setaside
    note = " ".join((note or "").split())
    if not note:
        raise SystemExit("releasing rows needs the person's statement of why the values are real")
    live = settings.live_path(f"contracts/{pipeline_id}.yaml")
    if not live.exists():
        raise SystemExit(f"unknown pipeline {pipeline_id}")
    present = {r.get("id") for r in (yaml.safe_load(live.read_text()) or {}).get("quarantine") or [] if isinstance(r, dict)}
    if rule_id not in present:
        raise SystemExit(f"the contract of {pipeline_id} has no quarantine rule {rule_id!r}")
    incs = [i["incident_id"] for i in setaside.pending_incidents(lifecycle, pipeline_id, rule_id)]
    return remove_rules(settings, lifecycle, pipeline_id, [rule_id], note, decided, incs, "")


def remove_rules(settings: Settings, lifecycle, pid: str, ids: list, note: str, decided: dict, incidents: list,
                 prop: str) -> dict:
    """Stage the contract without the rules, validate it on the full data, install it; the
    incidents (contained pending confirmation) are resolved as released."""
    from ..generation import job as G
    from ..generation.validate import validate_staged
    from ..state import now_iso
    live = settings.live_path(f"contracts/{pid}.yaml")
    incident_id = incidents[0] if incidents else ""
    who = decided.get("decided_by", "unknown")
    stamp = dt.datetime.now().strftime("%Y%m%d%H%M%S")
    rec = settings.proposals_dir / "_releases" / f"{prop or incident_id or pid}-{stamp}"
    st = rec / "staging"
    ws_root = live.parent.parent
    shutil.copytree(ws_root / "pipelines" / pid, st / "pipelines" / pid, ignore=shutil.ignore_patterns("__pycache__"))
    (st / "contracts").mkdir(parents=True)
    line = (f"released by {who}: quarantine rule(s) {', '.join(ids)} removed, the rows they set aside load again"
            + (f" (incident {incident_id})" if incident_id else "") + f": {note}")
    (st / "contracts" / f"{pid}.yaml").write_text(without_rules(live.read_text(), ids, line))
    from ..contracts import shared as SH
    SH.copy_into(live.parent, st / "contracts")
    from .checks import clean_trials, trial
    rep = validate_staged(st, pid, live.parent, settings.data_root, settings.restricted_files,
                          warehouse=settings.warehouse_db, replacing=pid, python=settings.python,
                          trial=trial(settings, rec / "work", "release") if settings.workspace_root else None)
    (rec / "validation.txt").write_text(rep.text())
    clean_trials(settings, rec.name)                  # the try is over: what it proved is in validation.txt
    doc = {"incident_id": incident_id, "proposal_id": prop, "pipeline_id": pid, "rules": ids, "note": note,
           **decided, "ok": rep.ok, "errors": rep.errors[:10]}
    (rec / "release.json").write_text(json.dumps(doc, indent=1, default=str))
    if not rep.ok:
        for iid in incidents[:1]:
            lifecycle.store.note(iid, f"release refused ({who}: {note}): the pipeline does not accept the rows: "
                                 + "; ".join(rep.errors[:2])[:300])
        raise SystemExit("the rows cannot be released: without the rule the pipeline does not pass on the data, so "
                         "nothing was changed and they stay set aside:\n  " + "\n  ".join(rep.errors[:6])
                         + "\nA check that rejects values a person calls real has to change first; that is a "
                           "proposal of its own.")
    G.install(rec, ws_root, pid)
    for iid in incidents:
        lifecycle.release_contained(iid, note, decided, f"rule(s) {', '.join(ids)} removed; record {rec.name}")
    for rid in ids:
        lifecycle.store.set_meta(f"setaside:decided:{pid}:{rid}", json.dumps(
            {"decision": "real", "by": who, "via": decided.get("decided_via", "unknown"),
             "at": decided.get("decided_at") or now_iso(), "note": note, "record": rec.name}))
    return {**doc, "record": str(rec), "incidents": incidents}
