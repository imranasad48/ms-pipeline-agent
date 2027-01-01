"""What became of an earlier change for the same finding (brief AC2, stage 3).

What a change IS is what it does to the contracts and the steps, not how its author describes it: version, log, remarks
and names of rules do not make it another one. The agent reads which changes were refused, and why, before it begins.

One that could not be INSTALLED is not offered again as it was while the files and the contracts are still the ones it
was refused with. One the OWNER refused may be right for another file, so it is offered when it comes again, and its
page says first that they refused it before, and the reason they gave."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import yaml

from ..contracts import rowrules as RR
from .reviewer import without_remarks

MARK, KIND = "change_mark", "change_kind"
LIMITS = (*RR.BOUND_KEYS, "max_fraction")             # learned anew with every delivery: another number is no other rule


def _without_limits(text: str | None) -> str | None:
    doc = yaml.safe_load(text or "") or {}
    for r in doc.get("quarantine") or [] if isinstance(doc, dict) else []:
        for k in LIMITS if isinstance(r, dict) else ():
            r.pop(k, None)
    return json.dumps(doc, sort_keys=True, default=str)


def mark(originals: Path, staging: Path, rels, loose: bool = False) -> str:
    """What the change does, as one short text: the same for the same change. ``loose``: also when only the limits of a
    rule that sets rows aside differ."""
    out = []
    for rel in sorted(rels):
        a, b = (without_remarks(rel, p.read_text(errors="replace")) if p.is_file() else None for p in (originals / rel, staging / rel))
        if a != b:
            squeeze = lambda t: None if t is None else " ".join(t.split()).lower() if rel.endswith(".sql") else t          # noqa: E731
            if loose and rel.startswith("contracts/"):
                a, b = _without_limits(a), _without_limits(b)
            if squeeze(a) != squeeze(b):
                out.append([rel, squeeze(a), squeeze(b)])
    return hashlib.sha256(json.dumps(out).encode()).hexdigest()[:24] if out else ""


def earlier(settings, case) -> list:
    """The changes for the same findings (the same check of the same source) that were refused, newest last."""
    from .proposals import REJECTED, _read_index
    mine = {(t["source_id"], t["check_id"]) for t in case.targets or [case.incident]}
    out = []
    for pid, e in sorted(_read_index(settings).items(), key=lambda x: str(x[1].get("created_at") or "")):
        refused = e.get("refused_at_install") or (e.get("reject_reason") if e.get("status") == REJECTED else "")
        if pid == case.proposal_id or not refused or not mine & {(e.get("source_id"), c) for c in e.get("check_ids") or [e.get("check_id")]}:
            continue
        out.append({"proposal": pid, "period": e.get("period"), "why": str(refused), "mark": e.get(MARK) or "", "kind": e.get(KIND) or "",
                    "by_system": bool(e.get("refused_at_install")), "with": e.get("refused_with") or "",
                    "by": "the system, when it was to be installed" if e.get("refused_at_install") else e.get("decided_by") or "a person"})
    return out


def tell(settings, case) -> list:
    """Written beside the case for the agent: what was refused before, with the change itself."""
    got = earlier(settings, case)
    if got:
        docs = []
        for x in got[-5:]:
            diff = ""
            for base in (settings.proposals_dir / "_archive", settings.proposals_dir, *([settings.records_dir] if settings.records_dir else [])):
                f = Path(base) / x["proposal"] / "diff.patch"
                if f.is_file():
                    diff = f.read_text(errors="replace")[:20_000]
                    break
            docs.append({"period": x["period"], "refused by": x["by"], "why": x["why"], "the change": diff})
        (case.staging / "case" / "refused.json").write_text(json.dumps(docs, indent=1))
    return got


def again(settings, case, refused: list) -> dict | None:
    """The change that could not be installed this one is, with everything as it was then."""
    from .asbefore import refused_with
    me, now = of(case), refused_with(settings)
    return next((x for x in reversed(refused) if me and now and x["by_system"] and x["mark"] == me and x["with"] == now), None)


def as_before(case, refused: list) -> dict | None:
    """The change a person refused that this one is again (another number in the limits of a rule makes no other change)."""
    me = of(case, loose=True)
    return next((x for x in reversed(refused) if me and not x["by_system"] and x["kind"] == me), None)


def words(rec: dict) -> str:
    return f"The same change was refused before, for {rec['period']}, by {rec['by']}: “{rec['why']}”. It was made again because the finding came again."


def _rels(case) -> set:
    more = {p.relative_to(case.staging).as_posix() for d in ("pipelines", "contracts") for p in (case.staging / d).rglob("*") if p.is_file() and "__pycache__" not in p.parts}
    return {*case.live_files, *(r for r in more if r.startswith("pipelines/"))}


def of(case, loose: bool = False) -> str:
    return mark(case.originals, case.staging, _rels(case), loose)
