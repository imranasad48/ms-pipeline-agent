"""What the healing agent said it found, read ONE way for the review, the evidence page, Home and the
emails (brief X6, faults 18 and 22): the whole diagnosis is the text between the proposal's own
"## Diagnosis" and the proposal's own next heading (the agent's text has headings of its own)."""
from __future__ import annotations

import json
import re
from pathlib import Path

# the headings healing/proposals.py writes itself, after the diagnosis and before it
OWN = ("Diagnosis", "Proposed change", "Validation (deterministic", "In the test area", "Decision")
_OWN = re.compile(r"^## (" + "|".join(map(re.escape, OWN)) + r").*$", re.M)
_CAUSE = re.compile(r"cause|what i saw|what happened|what was seen|summary|finding", re.I)


def section(md: str, name: str) -> str:
    """One of the proposal's own sections, whole ("" when it has none)."""
    parts = _OWN.split(md or "")
    for title, body in zip(parts[1::2], parts[2::2]):
        if title.startswith(name):
            return body.strip()
    return ""


def _flat(para: str) -> str:
    lines = [re.sub(r"^\s*(?:[-*]|\d+\.)\s+", "", ln).strip() for ln in para.splitlines()
             if ln.strip() and not ln.lstrip().startswith("#")]
    return re.sub(r"\*\*|`", "", " ".join(lines)).strip()


def _cut(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    whole = re.match(rf"(.{{40,{limit}}}[.!?])(?:\s|$)", text, re.S)      # whole sentences where they fit
    return whole.group(1) if whole else text[:limit].rsplit(" ", 1)[0] + " ..."


def short(folder, limit: int = 600) -> str:
    """What the agent found, in a sentence or two: its own one-sentence cause when it gave one, else the
    first prose of its diagnosis (of the part about the cause, when it has parts). "" when it said nothing."""
    folder = Path(folder)
    for f in (folder / "decision.json", folder / "staging" / "agent_out" / "decision.json"):
        try:
            said = " ".join(str(json.loads(f.read_text()).get("root_cause") or "").split())
        except (OSError, ValueError, AttributeError):
            continue
        if len(said) > 12 and " " in said:
            return _cut(re.sub(r"\*\*|`", "", said), limit)
    try:
        text = section((folder / "proposal.md").read_text(), "Diagnosis")
    except OSError:
        return ""
    if text.startswith("_no diagnosis"):
        return ""
    parts = re.split(r"^#{1,6} (.+)$", text, flags=re.M)
    titled = [("", parts[0]), *zip(parts[1::2], parts[2::2])]
    for _, body in [p for p in titled if _CAUSE.search(p[0])] + titled:
        for para in re.split(r"\n\s*\n|\n(?=\s*[-*] )", body):
            if (flat := _flat(para)) and not flat.startswith("```"):
                return _cut(flat, limit)
    return ""
