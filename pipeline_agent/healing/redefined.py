"""Which checks a staged patch redefined. Healing must not grade its own test.

A heal may propose changing what a check means. That can be right (the contract really changed),
but then the check proves nothing about the fix: before and after it are two different checks. So

  * every definition the patch changed is found here, deterministically, from the original and
    the staged files (no agent involved);
  * such a check never counts as evidence that the fix worked (healing/verdict.py: `non_evidence`);
  * the proposal lists each one with its definition before and after, and approving the proposal
    needs a second confirmation that names them (healing/proposals.py: apply_proposal).

A check's definition is
  runtime pipeline   the contract's `validation_checks` entry (type and params) and, for a check
                     of type custom, the code of its `@pipeline.check("<id>")` function
  legacy pipeline    the code of the pipeline's `validate` function: all its checks together ("*")
  detection          a source's declaration in the contract (everything but `observed`): what the
                     detection checks of that source are judged against
"""
from __future__ import annotations

import ast
import json
from pathlib import Path

import yaml

from ..contracts import shared as SH

ALL = "*"


def _yaml(path: Path) -> dict:
    try:
        doc = SH.load(path)
    except (OSError, yaml.YAMLError):
        return {}
    return doc if isinstance(doc, dict) else {}


def _functions(py: Path) -> tuple[dict, dict]:
    """({check id: code}, {function name: code}) of a pipeline module ({} if it does not parse)."""
    try:
        tree = ast.parse(Path(py).read_text())
    except (OSError, SyntaxError, ValueError):
        return {}, {}
    checks, named = {}, {}
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        code = ast.unparse(node)
        named[node.name] = code
        for dec in node.decorator_list:
            if (isinstance(dec, ast.Call) and isinstance(dec.func, ast.Attribute) and dec.func.attr == "check"
                    and dec.args and isinstance(dec.args[0], ast.Constant)):
                checks[str(dec.args[0].value)] = code
    return checks, named


def check_definitions(root: Path, pid: str, contract_rel: str, py_files: list) -> dict:
    """{check id: definition} for the pipeline files under `root` (a proposal's originals/ or staging/)."""
    raw = _yaml(Path(root) / contract_rel)
    code: dict = {}
    legacy: dict = {}
    for rel in py_files:
        c, named = _functions(Path(root) / rel)
        code.update(c)
        if "validate" in named:
            legacy[rel] = named["validate"]
    out: dict = {}
    for c in raw.get("validation_checks") or []:
        if not isinstance(c, dict) or not c.get("id"):
            continue
        d = {"type": c.get("type"), "params": c.get("params") or {}}
        if c.get("type") == "custom":
            sql = Path(root) / "pipelines" / pid / "tests" / f"{c['id']}.sql"
            d["code"] = sql.read_text() if raw.get("kind") == "dbt" and sql.is_file() else code.get(str(c["id"]), "")
        out[str(c["id"])] = d
    if "orchestration" not in raw and legacy:
        out[ALL] = {"type": "legacy validate()", "code": "\n\n".join(legacy[k] for k in sorted(legacy))}
    return out


def source_definitions(root: Path, contract_rel: str) -> dict:
    raw = _yaml(Path(root) / contract_rel)
    return {str(s["id"]): {k: v for k, v in s.items() if k not in ("id", "observed")}
            for s in raw.get("sources") or [] if isinstance(s, dict) and s.get("id")}


def _text(d) -> str:
    if d is None:
        return "(absent)"
    code = d.get("code") if isinstance(d, dict) else None
    head = json.dumps({k: v for k, v in d.items() if k != "code"}, sort_keys=True, default=str)
    return head + ("\n" + code if code else "")


def redefined(originals: Path, staging: Path, pid: str, contract_rel: str, py_files: list) -> dict:
    """{"checks": [{id, change, before, after}], "sources": [{id, fields, before, after}]}: every
    definition that differs between the original and the staged files."""
    staged_contract = contract_rel if (Path(staging) / contract_rel).exists() else None
    before = check_definitions(originals, pid, contract_rel, py_files)
    after = check_definitions(staging if staged_contract else originals, pid, contract_rel, py_files) \
        if staged_contract else _merge_code(before, originals, staging, pid, contract_rel, py_files)
    checks = []
    for cid in sorted(set(before) | set(after)):
        b, a = before.get(cid), after.get(cid)
        if b != a:
            checks.append({"id": cid, "change": "added" if b is None else "removed" if a is None else "changed",
                           "before": _text(b), "after": _text(a)})
    sources = []
    if staged_contract:
        sb, sa = source_definitions(originals, contract_rel), source_definitions(staging, contract_rel)
        for sid in sorted(set(sb) | set(sa)):
            b, a = sb.get(sid), sa.get(sid)
            if b != a:
                fields = sorted(k for k in set(b or {}) | set(a or {}) if (b or {}).get(k) != (a or {}).get(k))
                sources.append({"id": sid, "fields": fields,
                                "before": json.dumps({k: (b or {}).get(k) for k in fields}, sort_keys=True, default=str),
                                "after": json.dumps({k: (a or {}).get(k) for k in fields}, sort_keys=True, default=str)})
    return {"checks": checks, "sources": sources}


def _merge_code(before: dict, originals: Path, staging: Path, pid: str, contract_rel: str, py_files: list) -> dict:
    """The contract is not staged (ablation): definitions = the original contract's entries with the
    staged code."""
    tmp = check_definitions(originals, pid, contract_rel, [])
    code: dict = {}
    legacy: dict = {}
    for rel in py_files:
        c, named = _functions(Path(staging) / rel)
        code.update(c)
        if "validate" in named:
            legacy[rel] = named["validate"]
    for cid, d in tmp.items():
        if d.get("type") == "custom":
            d["code"] = code.get(cid, "")
    if ALL in before:
        tmp[ALL] = {"type": "legacy validate()", "code": "\n\n".join(legacy[k] for k in sorted(legacy))}
    return tmp


def together(red: dict, more: dict, pid: str) -> dict:
    """The definitions two tables' files change, as one list: another table's check carries that table's name."""
    have = {s["id"] for s in red.get("sources") or []}
    return {"checks": [*(red.get("checks") or []), *({**c, "id": f"{pid}/{c['id']}"} for c in more.get("checks") or [])],
            "sources": [*(red.get("sources") or []), *(s for s in more.get("sources") or [] if s["id"] not in have)]}


def names(red: dict) -> list:
    """What an approver must name to approve: check ids, and `source:<id>` for a changed source declaration."""
    return [c["id"] if c["id"] != ALL else "validate()" for c in red.get("checks") or []] + \
           [f"source:{s['id']}" for s in red.get("sources") or []]


def non_evidence(red: dict, keys) -> set:
    """The result keys (validate:<id>, the validate phase, detect:<source>:<check>) that cannot
    count as evidence."""
    ids = {c["id"] for c in red.get("checks") or []}
    srcs = {s["id"] for s in red.get("sources") or []}
    out = set()
    for k in keys:
        if k.startswith("validate:") and (ALL in ids or k[len("validate:"):] in ids):
            out.add(k)
        elif k == "step:validate" and ids:
            out.add(k)                  # the phase passes or fails by its checks: one of them was redefined
        elif k.startswith("detect:") and k.split(":", 2)[1] in srcs:
            out.add(k)
    return out


def markdown(red: dict) -> list:
    """The proposal's own section for redefined checks ([] when nothing was redefined)."""
    if not (red.get("checks") or red.get("sources")):
        return []
    L = ["## Check definitions changed by this proposal", "",
         "**This proposal changes what the following checks mean.** A redefined check is never counted "
         "as evidence that the fix works, and approving the proposal needs a second confirmation that "
         "names each of them.", ""]
    for c in red.get("checks") or []:
        name = "validate() (every check of this pipeline)" if c["id"] == ALL else c["id"]
        L += [f"### `{name}` ({c['change']})", "", "Before:", "", "```", c["before"], "```", "",
              "After:", "", "```", c["after"], "```", ""]
    for s in red.get("sources") or []:
        L += [f"### source `{s['id']}`: declaration changed ({', '.join(s['fields'])})", "",
              "The detection checks of this source are judged against its declaration.", "",
              "Before:", "", "```", s["before"], "```", "", "After:", "", "```", s["after"], "```", ""]
    return L
