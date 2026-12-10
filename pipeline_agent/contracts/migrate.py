"""The system migrating its own contract format: the destination becomes storage-neutral.

A contract used to say `destination: {type: sqlite, table: ..., path: "${WAREHOUSE_DB}", ...}`.
Where a table is kept is not the contract's to say: the workspace's storage setting decides
(workspace.yaml `storage`, `pa storage use`). The destination now names the table, its load-time
column and its load mode, nothing else.

``pa contracts migrate`` rewrites every contract of the workspace that still carries `type` or
`path` in its destination. The rewrite is of the text: only those two entries are taken out, every
other character of the file stays as it is. Each file is checked before it is written: the new
text must parse to exactly the old contract without those two entries, and must pass the contract
schema; if either does not hold, nothing is written for that file and the command says so. What
was done is appended to <workspace>/history/contract_migrations.jsonl (who, when, the content
hash before and after). Running it again changes nothing. ``--check`` only reports.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from pathlib import Path

import yaml

GONE = ("type", "path")
NAME = "destination-storage-neutral"


def needs(raw: dict) -> bool:
    d = raw.get("destination") if isinstance(raw, dict) else None
    return isinstance(d, dict) and any(k in d for k in GONE)


def _block(lines: list) -> tuple:
    at = next((i for i, ln in enumerate(lines) if re.match(r"^destination\s*:", ln)), None)
    if at is None:
        raise ValueError("the contract has no destination")
    end = at + 1
    while end < len(lines) and (not lines[end].strip() or lines[end][:1] in " \t#"):
        end += 1
    while end > at + 1 and not lines[end - 1].strip():           # blank lines after it are not part of it
        end -= 1
    return at, end


def _split_flow(body: str) -> list:
    """The entries of a flow mapping's inside, split at the commas that separate them."""
    out, cur, depth, quote = [], "", 0, None
    for ch in body:
        if quote:
            cur += ch
            if ch == quote:
                quote = None
            continue
        if ch in "\"'":
            quote = ch
        elif ch in "{[":
            depth += 1
        elif ch in "}]":
            depth -= 1
        if ch == "," and depth == 0:
            out.append(cur)
            cur = ""
        else:
            cur += ch
    if cur.strip():
        out.append(cur)
    return out


def neutral_text(text: str) -> str:
    """The contract text with `type` and `path` taken out of its destination (inline or block)."""
    lines = text.split("\n")
    at, end = _block(lines)
    if "{" in lines[at]:
        block = "\n".join(lines[at:end])
        open_, close = block.index("{"), block.rindex("}")
        kept = [e.strip() for e in _split_flow(block[open_ + 1:close])
                if e.strip() and e.split(":", 1)[0].strip().strip("\"'") not in GONE]
        new = (block[:open_ + 1] + ", ".join(kept) + block[close:]).split("\n")
    else:
        new = [lines[at]] + [ln for ln in lines[at + 1:end]
                             if not re.match(r"^\s+[\"']?(%s)[\"']?\s*:" % "|".join(GONE), ln)]
    return "\n".join(lines[:at] + new + lines[end:])


def plan(path: Path) -> dict:
    """What the migration would do to one contract file: {"file", "change": bool, "why_not", "text"}."""
    from . import schema as CS
    from . import shared as SH
    path = Path(path)
    text = path.read_text()
    doc = {"file": path.name, "change": False, "why_not": None, "text": None}
    try:
        old = yaml.safe_load(text)
    except yaml.YAMLError as e:
        doc["why_not"] = f"not valid YAML ({str(e)[:120]})"
        return doc
    if not needs(old):
        return doc
    try:
        new_text = neutral_text(text)
        new = yaml.safe_load(new_text)
    except (ValueError, yaml.YAMLError) as e:
        doc["why_not"] = f"its destination could not be rewritten ({str(e)[:120]})"
        return doc
    want = {**old, "destination": {k: v for k, v in old["destination"].items() if k not in GONE}}
    if new != want:
        doc["why_not"] = "the rewritten text does not read back as the same contract without type and path"
        return doc
    try:
        errors = CS.validate_contract(SH.resolve(new, SH.declarations(path.parent)))
    except SH.SharedError as e:
        errors = list(e.errors)
    if errors:
        doc["why_not"] = "the rewritten contract is not valid: " + "; ".join(str(x) for x in errors[:3])
        return doc
    doc.update(change=True, text=new_text)
    return doc


def migrate(contracts_dir: Path, log: Path | None = None, actor: str = "unknown", check: bool = False) -> list:
    """Migrate every contract in the folder. Returns one record per file that needed it:
    {"file", "done", "why_not", "before", "after"}."""
    out = []
    for p in sorted(Path(contracts_dir).glob("*.yaml")):
        doc = plan(p)
        if not doc["change"] and not doc["why_not"]:
            continue
        rec = {"file": doc["file"], "done": False, "why_not": doc["why_not"],
               "before": hashlib.sha256(p.read_bytes()).hexdigest(), "after": None}
        if doc["change"]:
            rec["after"] = hashlib.sha256(doc["text"].encode()).hexdigest()
            if not check:
                tmp = p.with_suffix(".yaml.tmp")
                tmp.write_text(doc["text"])
                tmp.replace(p)
                rec["done"] = True
        out.append(rec)
    done = [r for r in out if r["done"]]
    if done and log is not None:
        Path(log).parent.mkdir(parents=True, exist_ok=True)
        with open(log, "a") as f:
            f.write(json.dumps({"migration": NAME, "at": dt.datetime.now().isoformat(timespec="seconds"), "by": actor,
                                "what": "destination.type and destination.path removed: the workspace's storage "
                                        "setting decides where a table is kept",
                                "files": [{k: r[k] for k in ("file", "before", "after")} for r in done]}) + "\n")
    return out
