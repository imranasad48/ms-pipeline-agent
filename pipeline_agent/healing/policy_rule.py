"""A containment the treatment policy asks for (treatment.py: "set the affected rows aside").

No agent: the quarantine rule each finding points at (its row rule) is added to the staged
contract, with the largest share the policy allows, the contract's version raised and a change_log
entry naming the policy. It then goes through the same validation as an agent's CONTAIN
(healing/heal.py: exactly the failing rows are set aside and nothing else changed), and only a
contract that passes is installed, as the decision of the person who set the policy.
"""
from __future__ import annotations

import json
import re

import yaml

from .. import treatment as T
from .case import Case


def with_rules(text: str, rules: list, entry: str) -> str:
    """The contract text with these quarantine rules added, its version raised and `entry` appended
    to its change_log. Edited as text where the result reads back as exactly that; else written anew."""
    old = yaml.safe_load(text)
    want = json.loads(json.dumps(old, default=str))
    want["quarantine"] = [*(old.get("quarantine") or []), *rules]
    want["version"] = int(old.get("version") or 1) + 1
    want["change_log"] = [*(old.get("change_log") or []), entry]
    try:
        out, section, q_end, q_indent, q_seen, log_end, log_indent = [], None, None, None, False, None, "- "
        for ln in text.split("\n"):
            top = bool(ln) and ln[:1] not in " \t#-"
            if top:
                section = ln.split(":", 1)[0]
                q_seen = q_seen or section == "quarantine"
            if re.match(r"^version\s*:\s*\d+\s*$", ln):
                ln = f"version: {want['version']}"
            out.append(ln)
            item = re.match(r"^(\s*-\s+)", ln)
            if section == "quarantine" and not top and ln.strip() and not ln.lstrip().startswith("#"):
                q_end = len(out)
                if item and q_indent is None:
                    q_indent = item.group(1)
            if item and section == "change_log":
                log_end, log_indent = len(out), item.group(1)
        if q_seen and q_indent is None:
            raise ValueError("a quarantine section without items")
        if log_end is None:
            raise ValueError("no change_log list to append to")
        lines = [(q_indent or "- ") + json.dumps(r) for r in rules]
        if q_end is None:
            while out and not out[-1].strip():
                out.pop()
            out += ["quarantine:", *["- " + json.dumps(r) for r in rules], ""]
            out.insert(log_end, log_indent + json.dumps(entry))
        elif q_end <= log_end:
            out.insert(log_end, log_indent + json.dumps(entry))
            out[q_end:q_end] = lines
        else:
            out[q_end:q_end] = lines
            out.insert(log_end, log_indent + json.dumps(entry))
        new = "\n".join(out)
        if json.loads(json.dumps(yaml.safe_load(new), default=str)) == want:
            return new
    except (ValueError, yaml.YAMLError, re.error):
        pass
    return yaml.safe_dump(want, sort_keys=False, allow_unicode=True, width=120)


def stage_rules(settings, case: Case, fractions: dict) -> dict:
    """Stands where the agent session stands in the heal: writes the rule(s) into the staged
    contract and the decision (CONTAIN), or an ESCALATE that says why no rule can do it."""
    out = case.staging / "agent_out"
    out.mkdir(parents=True, exist_ok=True)
    path = case.staging / case.contract_rel
    text = path.read_text()
    contract = yaml.safe_load(text) or {}
    rules, why = [], ""
    try:
        for t in case.targets or [case.incident]:
            rule = T.quarantine_rule(t, float(fractions.get(t["incident_id"]) or T.DEFAULT_FRACTION),
                                     {**contract, "quarantine": [*(contract.get("quarantine") or []), *rules]})
            rules.append(rule)
    except (T.PolicyError, KeyError, TypeError, ValueError) as ex:
        why = str(ex) or type(ex).__name__
    if why:
        (out / "diagnosis.md").write_text(
            "The workspace's treatment policy says to set the affected rows aside, but no rule can do that for this "
            f"finding: {why}.\n\nNothing was changed. A person has to decide.\n")
        (out / "decision.json").write_text(json.dumps({"decision": "ESCALATE", "root_cause": why, "attempts": 1}))
        return {"ok": True, "error": None}
    ids = ", ".join(r["id"] for r in rules)
    entry = f"treatment policy: quarantine rule(s) {ids} added (set the affected rows aside)"
    path.write_text(with_rules(text, rules, entry))
    for other in case.others:                      # one answer for every table that reads the source
        p = case.staging / f"contracts/{other}.yaml"
        have = {r.get("id") for r in (yaml.safe_load(p.read_text()) or {}).get("quarantine") or []}
        p.write_text(with_rules(p.read_text(), [r for r in rules if r["id"] not in have], entry))
    (out / "diagnosis.md").write_text(
        "The workspace's treatment policy says findings of this kind are handled by setting the affected rows aside.\n\n"
        + "".join(f"- rule `{r['id']}` on source `{r['source']}`: {r['rule']}"
                  f"{' on ' + str(r.get('column') or r.get('columns')) if r.get('column') or r.get('columns') else ''}, "
                  f"at most {r['max_fraction']:.0%} of one file's rows\n" for r in rules)
        + "\nNo agent was involved: the rule is the one the finding itself points at. The rows it selects are kept "
          "out of the table and kept, with the reason; if a file ever holds more of them than the largest share, "
          "the load stops instead.\n")
    (out / "decision.json").write_text(json.dumps(
        {"decision": "CONTAIN", "root_cause": "treatment policy: set the affected rows aside", "attempts": 1,
         "files_changed": [case.contract_rel, *(f"contracts/{o}.yaml" for o in case.others)]}))
    return {"ok": True, "error": None}


def stamped(text: str, version: int, entry: str, logged: int) -> str:
    """The contract text with this version, and with ``entry`` at the end of its change_log when that holds no more than
    ``logged`` lines. Edited as text where the result reads back as exactly that; else written anew."""
    old = yaml.safe_load(text)
    log = list(old.get("change_log") or [])
    want = {**old, "version": max(version, int(old.get("version") or 0)), "change_log": log if len(log) > logged else [*log, entry]}
    lines = text.rstrip("\n").split("\n")
    out, section, end, indent = [], None, None, "- "
    for ln in lines:
        if ln and ln[:1] not in " \t#-":
            section = ln.split(":", 1)[0]
        out.append(f"version: {want['version']}" if re.match(r"^version\s*:\s*\d+\s*$", ln) else ln)
        item = re.match(r"^(\s*-\s+)", ln)
        if section == "change_log" and ln.strip():
            end = len(out)
            indent = item.group(1) if item else indent
    if "version" not in old:
        out.insert(0, f"version: {want['version']}")
        end = end + 1 if end is not None else None
    if len(want["change_log"]) > len(log):
        if end is None:
            out += ["change_log:", "- " + json.dumps(entry)]
        else:
            out.insert(end, indent + json.dumps(entry))
    new = "\n".join(out) + "\n"
    try:
        if yaml.safe_load(new) == want:
            return new
    except yaml.YAMLError:
        pass
    return yaml.safe_dump(want, sort_keys=False, allow_unicode=True, width=120)
