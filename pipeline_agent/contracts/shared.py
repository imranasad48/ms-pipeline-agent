"""A source used by more than one pipeline is declared once.

    <contracts>/shared/sources.yaml          the one declaration of every shared source
        sources:
          - id: orders_csv
            format: csv
            ...                              exactly what a contract's own source declaration holds

    <contracts>/<pipeline>.yaml              each contract that reads it names it by id
        sources:
          - {shared: orders_csv}
          - id: something_only_this_pipeline_reads
            ...

Reading a contract (`load`, used wherever a contract is read) puts the shared declaration in the
place of the reference, so everything downstream sees an ordinary contract: the runtime, detection,
learning, healing and the dashboard are unchanged, and a source's fingerprint, its learned values
and its incident history do not depend on where it is declared. A declaration that came from the
shared file is a `SharedDecl` (a dict), which is how the set validator tells "the same declaration,
referenced twice" from "declared twice".

Rules (contracts/schema.py `validate_set`):
  * a source id, or the same files under another id, is declared in ONE place: in one contract, or
    in the shared file. Two declarations are an error whether or not they agree;
  * a reference names a source the shared file declares.

Because a pipeline holds only a reference, replacing one pipeline never touches the declaration
the others read: the contract set is valid before, during and after.

`convert` is the deterministic migration: every source that several contracts declare (identically)
moves to the shared file and each contract keeps a reference. `reuse` is the same step for a staged
contract of the generation job: a source that exists already is referenced, never declared again.
"""
from __future__ import annotations

import copy
import json
import os
import re
from pathlib import Path

import yaml

DIR, FILE = "shared", "sources.yaml"
HEADER = ("# Sources used by more than one pipeline: declared once here, referenced from each contract\n"
          "# as `- {shared: <id>}` (docs/contract.md, \"Shared sources\"). A change here changes the source\n"
          "# for every pipeline that reads it.\n")


class SharedDecl(dict):
    """A source declaration that came from the shared file."""


yaml.add_representer(SharedDecl, yaml.representer.SafeRepresenter.represent_dict, Dumper=yaml.SafeDumper)


class SharedError(ValueError, yaml.YAMLError):
    """The shared file cannot be read as what it must be. Also a YAMLError: wherever an unreadable
    contract is tolerated, a contract whose shared declarations are unreadable is too."""

    def __init__(self, errors: list):
        self.errors = list(errors)
        super().__init__("; ".join(self.errors))


def path(contracts_dir) -> Path:
    return Path(contracts_dir) / DIR / FILE


def is_ref(s) -> bool:
    return isinstance(s, dict) and set(s) == {"shared"}


def declarations(contracts_dir) -> dict:
    """{source id: SharedDecl} of a contracts folder ({} without a shared file). SharedError when
    the file is not what it must be (each declaration's own rules are the contract validator's)."""
    p = path(contracts_dir)
    if not p.is_file():
        return {}
    try:
        doc = yaml.safe_load(p.read_text())
    except yaml.YAMLError as e:
        raise SharedError([f"{DIR}/{FILE}: not valid YAML: {e}"]) from None
    if doc is None:
        return {}
    if not isinstance(doc, dict) or set(doc) - {"sources"} or not isinstance(doc.get("sources"), list):
        raise SharedError([f"{DIR}/{FILE}: must be a mapping with one key, `sources` (a list of declarations)"])
    out, errors = {}, []
    for i, s in enumerate(doc["sources"]):
        if not isinstance(s, dict) or not isinstance(s.get("id"), str):
            errors.append(f"{DIR}/{FILE}: sources[{i}] must be a source declaration with an id")
        elif s["id"] in out:
            errors.append(f"{DIR}/{FILE}: source {s['id']!r} is declared twice")
        else:
            out[s["id"]] = SharedDecl(s)
    if errors:
        raise SharedError(errors)
    return out


def validate_declarations(decls: dict) -> list:
    """The contract validator's errors for each shared declaration."""
    from .schema import _Errors, _source
    e = _Errors()
    for sid, s in decls.items():
        _source(e, f"{DIR}/{FILE}: sources.{sid}", dict(s))
    return list(e)


def resolve(raw, decls: dict):
    """The contract document with every reference replaced by its shared declaration. A reference
    to a source the shared file does not declare is left as it is (the validator names it)."""
    if not isinstance(raw, dict) or not isinstance(raw.get("sources"), list):
        return raw
    if not any(is_ref(s) for s in raw["sources"]):
        return raw
    out = dict(raw)
    out["sources"] = [SharedDecl(copy.deepcopy(dict(decls[s["shared"]]))) if is_ref(s) and s["shared"] in decls else s
                      for s in raw["sources"]]
    return out


def load(contract_path):
    """One contract file as a document, shared sources resolved from the folder it is in. Raises
    what reading it raises (OSError, yaml.YAMLError) and SharedError for a broken shared file."""
    contract_path = Path(contract_path)
    return resolve(yaml.safe_load(contract_path.read_text()), declarations(contract_path.parent))


def references(raw) -> list:
    """The shared source ids an unresolved contract document references."""
    return [s["shared"] for s in (raw.get("sources") or []) if is_ref(s)] if isinstance(raw, dict) else []


def comparable(s: dict) -> dict:
    return {k: v for k, v in dict(s).items() if k != "observed"}


def files_key(s: dict) -> str | None:
    """What identifies "the same files": the path pattern and, inside one file, the table, sheet or
    records path a declaration reads."""
    if not isinstance(s, dict) or not isinstance(s.get("path_pattern"), str):
        return None
    rd = s.get("reader") if isinstance(s.get("reader"), dict) else {}
    inner = {k: rd[k] for k in ("table", "sheet", "records_path", "query") if k in rd}
    return json.dumps([os.path.normpath(s["path_pattern"]), inner], sort_keys=True, default=str)


def patterns(s: dict) -> list:
    """Every path pattern a source is or was delivered under, the present one first."""
    return list(dict.fromkeys([str(s.get("path_pattern") or ""), *(str(x["path_pattern"]) for x in s.get("earlier") or []
                                                                    if isinstance(x, dict) and x.get("path_pattern"))]))


def unread(contracts_dir) -> list:
    """The ids of the shared declarations no contract of the folder refers to."""
    read = set()
    for c in sorted(Path(contracts_dir).glob("*.yaml")):
        try:
            read |= set(references(yaml.safe_load(c.read_text())))
        except (OSError, yaml.YAMLError):
            return []                                  # an unreadable contract may be its reader
    try:
        return sorted(set(declarations(contracts_dir)) - read)
    except SharedError:
        return []


def drop_unread(contracts_dir, keep_in=None) -> list:
    """Take the declarations nothing reads any more out of the shared file (brief X8, C2: the description of a
    source whose last table was removed stood in the way of building it anew). The file as it was goes to
    ``keep_in``. Returns the ids that were taken out."""
    p, gone = path(contracts_dir), unread(contracts_dir)
    if not gone:
        return []
    if keep_in is not None:
        dst = Path(keep_in) / "contracts" / DIR / FILE
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(p.read_bytes())
    left = {sid: d for sid, d in declarations(contracts_dir).items() if sid not in gone}
    if not left:
        p.unlink()
        return gone
    text = p.read_text()
    out = HEADER + "sources:\n"
    for sid, d in left.items():
        own = declaration_text(text, sid)
        out += own if own and yaml.safe_load(own) == [dict(d)] else _dump_decl(d)
    _write(p, out)
    return gone


def copy_into(live_contracts, staged_contracts) -> None:
    """Put the live shared file beside staged contracts, so they resolve the same way."""
    src, dst = path(live_contracts), path(staged_contracts)
    if src.is_file() and not dst.exists():
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(src.read_bytes())


# ------------------------------------------------------------------ writing
def _dump_decl(s: dict) -> str:
    body = yaml.safe_dump([json.loads(json.dumps(dict(s), default=str))], sort_keys=False, allow_unicode=True,
                          width=110, default_flow_style=None)
    return body


def _blocks(text: str):
    """(lines, first, end, indent, [(start, stop)]) of the items of a contract text's `sources` list."""
    lines = text.split("\n")
    start = next(i for i, ln in enumerate(lines) if re.match(r"^sources\s*:\s*(#.*)?$", ln))
    end = next((i for i in range(start + 1, len(lines)) if lines[i] and lines[i][:1] not in " \t#-"), len(lines))
    item = re.compile(r"^(\s*)-(\s+)")
    first = next(i for i in range(start + 1, end) if item.match(lines[i]))
    indent = item.match(lines[first]).group(1)
    starts = [i for i in range(first, end) if item.match(lines[i]) and item.match(lines[i]).group(1) == indent]
    return lines, first, end, indent, [(i, starts[n + 1] if n + 1 < len(starts) else end) for n, i in enumerate(starts)]


def declaration_text(text: str, sid: str) -> str | None:
    """The text of one source declaration as a contract writes it (its comments included), as a
    list item at the left margin; None when it cannot be cut out faithfully."""
    try:
        lines, _, _, indent, spans = _blocks(text)
        for i, j in spans:
            block = lines[i:j]
            while block and (not block[-1].strip() or block[-1].lstrip().startswith("#")):
                block.pop()
            doc = yaml.safe_load("\n".join(block))
            if isinstance(doc, list) and doc and isinstance(doc[0], dict) and doc[0].get("id") == sid:
                if any(ln.strip() and not ln.startswith(indent) for ln in block):
                    return None
                out = "\n".join(ln[len(indent):] for ln in block) + "\n"
                return out if yaml.safe_load(out) == doc else None
    except (StopIteration, yaml.YAMLError, AttributeError, IndexError):
        pass
    return None


def write_declarations(contracts_dir, decls: dict, texts: dict | None = None) -> Path:
    """Write the shared file (existing text is kept; new declarations are appended). ``texts``:
    {source id: the declaration as its contract wrote it} to keep its comments and layout."""
    p = path(contracts_dir)
    have = declarations(contracts_dir) if p.is_file() else {}
    new = {sid: s for sid, s in decls.items() if sid not in have}
    if not new and p.is_file():
        return p
    text = p.read_text() if p.is_file() else HEADER + "sources:\n"
    if not text.endswith("\n"):
        text += "\n"
    for sid in sorted(new):
        own = (texts or {}).get(sid)
        text += own if own and yaml.safe_load(own) == [dict(new[sid])] else _dump_decl(new[sid])
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + ".tmp")
    tmp.write_text(text)
    got = yaml.safe_load(text)
    want = {**{k: comparable(v) for k, v in have.items()}, **{k: comparable(v) for k, v in new.items()}}
    if {s["id"]: comparable(s) for s in got["sources"]} != json.loads(json.dumps(want, default=str)) and \
            {s["id"]: comparable(s) for s in got["sources"]} != want:
        tmp.unlink()
        raise SharedError([f"{DIR}/{FILE}: could not be written faithfully"])
    os.replace(tmp, p)
    return p


def redeclare(path: Path, sid: str, decl: dict) -> None:
    """The declaration in its file, written over the one that is there; every comment outside it stays."""
    text = path.read_text()
    want = yaml.safe_load(text)
    want["sources"] = [decl if isinstance(s, dict) and s.get("id") == sid else s for s in want["sources"]]
    block = declaration_text(text, sid)
    if block is not None:
        new = yaml.safe_dump([decl], sort_keys=False, allow_unicode=True, width=110, default_flow_style=None)
        lines, at = text.split("\n"), None
        first = block.split("\n", 1)[0]
        for i, ln in enumerate(lines):
            if ln.strip() == first.strip():
                at = i
                break
        if at is not None:
            indent = lines[at][:len(lines[at]) - len(lines[at].lstrip())]
            out = "\n".join(lines[:at] + [indent + x if x else x for x in new.rstrip("\n").split("\n")] + lines[at + len(block.rstrip("\n").split("\n")):])
            try:
                if yaml.safe_load(out) == want:
                    path.write_text(out)
                    return
            except yaml.YAMLError:
                pass
    path.write_text("".join(ln + "\n" for ln in text.split("\n") if ln.startswith("#"))
                    + yaml.safe_dump(want, sort_keys=False, allow_unicode=True, width=110))


def with_references(text: str, ids) -> str:
    """The contract text with the declarations of those sources replaced by references. Edited as
    text (comments and layout of everything else stay) where the result reads back as exactly that;
    otherwise the document is written anew."""
    ids = set(ids)
    old = yaml.safe_load(text)
    want = dict(old)
    want["sources"] = [({"shared": s["id"]} if isinstance(s, dict) and s.get("id") in ids else s) for s in old["sources"]]
    try:
        lines, first, end, indent, spans = _blocks(text)
        out = lines[:first]
        for i, j in spans:
            block = lines[i:j]
            doc = yaml.safe_load("\n".join(block))
            sid = doc[0].get("id") if isinstance(doc, list) and doc and isinstance(doc[0], dict) else None
            if sid in ids:
                tail = []
                while block and (not block[-1].strip() or block[-1].lstrip().startswith("#")):
                    tail.insert(0, block.pop())            # blank lines / comments before the next item
                out += [f"{indent}- {{shared: {sid}}}"] + tail
            else:
                out += block
        out += lines[end:]
        new = "\n".join(out)
        if yaml.safe_load(new) == want:
            return new
    except (StopIteration, yaml.YAMLError, AttributeError, IndexError):
        pass
    return yaml.safe_dump(want, sort_keys=False, allow_unicode=True, width=110)


def _write(p: Path, text: str) -> None:
    tmp = p.with_name("." + p.name + ".tmp")
    tmp.write_text(text)
    os.replace(tmp, p)


# ------------------------------------------------------------------ the converter
def plan(contracts_dir, extra: dict | None = None) -> dict:
    """What `convert` would do: {"move": {source id: [contract files]}, "errors": [...]}. A source
    several contracts declare moves to the shared file; so does one a contract declares although
    the shared file has it. ``extra``: {file name: unresolved document} to consider beside the
    folder's own contracts (a staged contract)."""
    contracts_dir = Path(contracts_dir)
    errors: list = []
    try:
        shared = declarations(contracts_dir)
    except SharedError as e:
        return {"move": {}, "errors": e.errors}
    docs: dict = {}
    for p in sorted(contracts_dir.glob("*.yaml")):
        try:
            docs[p.name] = yaml.safe_load(p.read_text())
        except yaml.YAMLError as e:
            errors.append(f"{p.name}: not valid YAML: {e}")
    docs.update(extra or {})
    by: dict = {}
    for name, raw in sorted(docs.items()):
        for s in (raw.get("sources") or []) if isinstance(raw, dict) else []:
            if isinstance(s, dict) and s.get("id") and not is_ref(s):
                by.setdefault(s["id"], []).append((name, s))
    move: dict = {}
    for sid, decls in sorted(by.items()):
        if len(decls) < 2 and sid not in shared:
            continue
        ref = comparable(shared[sid]) if sid in shared else comparable(decls[0][1])
        differ = [n for n, d in decls if comparable(d) != ref]
        if differ:
            where = f"{DIR}/{FILE}" if sid in shared else decls[0][0]
            fields = sorted({k for n, d in decls for k in set(ref) | set(comparable(d)) if ref.get(k) != comparable(d).get(k)})
            errors.append(f"source {sid!r} is declared differently in {', '.join(differ)} than in {where} "
                          f"({', '.join(fields)}): make the declarations agree first; which one is right is a "
                          "decision, not a conversion")
            continue
        move[sid] = [n for n, _ in decls]
    return {"move": move, "errors": errors, "_docs": docs, "_by": by, "_shared": shared}


def convert(contracts_dir, dry_run: bool = False) -> dict:
    """Move every source that is declared more than once into the shared file and leave a reference
    in each contract. Deterministic and idempotent; what each contract resolves to is unchanged
    (checked before anything is written). Returns {"moved": {id: [files]}, "errors": [...],
    "files": [paths written]}."""
    contracts_dir = Path(contracts_dir)
    pl = plan(contracts_dir)
    if pl["errors"] or not pl["move"]:
        return {"moved": {}, "errors": pl["errors"], "files": []}
    before = {p.name: load(p) for p in sorted(contracts_dir.glob("*.yaml"))}
    new_decls = {sid: pl["_by"][sid][0][1] for sid in pl["move"] if sid not in pl["_shared"]}
    texts = {}
    for name in sorted({n for files in pl["move"].values() for n in files}):
        ids = [sid for sid, files in pl["move"].items() if name in files]
        texts[name] = with_references((contracts_dir / name).read_text(), ids)
    # prove the conversion changes nothing a reader sees, before writing
    all_decls = {**pl["_shared"], **{k: SharedDecl(v) for k, v in new_decls.items()}}
    for name, text in texts.items():
        after = resolve(yaml.safe_load(text), all_decls)
        a = {**after, "sources": [comparable(s) for s in after["sources"]]}
        b = {**before[name], "sources": [comparable(s) for s in before[name]["sources"]]}
        if json.dumps(a, sort_keys=True, default=str) != json.dumps(b, sort_keys=True, default=str):
            return {"moved": {}, "errors": [f"{name}: the converted contract would not read the same; nothing written"],
                    "files": []}
    out = {"moved": pl["move"], "errors": [], "files": []}
    if dry_run:
        return out
    own = {sid: declaration_text((contracts_dir / pl["_by"][sid][0][0]).read_text(), sid) for sid in new_decls}
    out["files"].append(str(write_declarations(contracts_dir, new_decls, own)))
    for name, text in texts.items():
        _write(contracts_dir / name, text)
        out["files"].append(str(contracts_dir / name))
    return out


# ------------------------------------------------------------------ a staged contract (generation)
def reuse(staged_contract, live_contracts, replacing: str | None = None) -> list:
    """Make a staged contract reuse the declarations that exist: a source the shared file declares,
    or one another live contract declares, is referenced, not declared again. The staged contract is
    rewritten in place; a source another contract declares is put into the STAGED shared file (the
    install moves it in the workspace, `promote`). Returns report lines. A staged declaration that
    differs from the existing one is replaced by it and the difference is reported: the existing
    declaration is the one every other reader was validated with."""
    staged_contract, live_contracts = Path(staged_contract), Path(live_contracts)
    lines: list = []
    try:
        raw = yaml.safe_load(staged_contract.read_text())
    except (OSError, yaml.YAMLError):
        return lines
    if not isinstance(raw, dict) or not isinstance(raw.get("sources"), list):
        return lines
    copy_into(live_contracts, staged_contract.parent)
    try:
        shared = declarations(staged_contract.parent)
    except SharedError:
        return lines
    others: dict = {}                                   # id -> (contract file, declaration) in the live set
    for p in sorted(live_contracts.glob("*.yaml")) if live_contracts.is_dir() else []:
        if p.stem in (staged_contract.stem, replacing):
            continue
        try:
            doc = yaml.safe_load(p.read_text())
        except yaml.YAMLError:
            continue
        for s in (doc.get("sources") or []) if isinstance(doc, dict) else []:
            if isinstance(s, dict) and s.get("id") and not is_ref(s):
                others.setdefault(s["id"], (p.name, s))
    to_ref, promote = [], {}
    for s in raw["sources"]:
        sid = s.get("shared") if is_ref(s) else s.get("id") if isinstance(s, dict) else None
        if sid is None or (is_ref(s) and sid in shared):
            continue
        existing = shared.get(sid) or (others.get(sid) or (None, None))[1]
        if existing is None:
            continue
        if sid not in shared:
            promote[sid] = existing
            lines.append(f"source {sid}: already declared in contracts/{others[sid][0]}; it becomes a shared "
                         f"source ({DIR}/{FILE}) that both contracts reference")
        if not is_ref(s):
            to_ref.append(sid)
            diff = sorted(k for k in set(comparable(s)) | set(comparable(existing))
                          if comparable(s).get(k) != comparable(existing).get(k))
            lines.append(f"source {sid}: the existing declaration is reused"
                         + (f"; the staged one differed in {', '.join(diff)} and was not taken" if diff else ""))
    if promote:
        write_declarations(staged_contract.parent, promote,
                           {sid: declaration_text((live_contracts / others[sid][0]).read_text(), sid) for sid in promote})
    if to_ref:
        _write(staged_contract, with_references(staged_contract.read_text(), to_ref))
    return lines


def promote(staged_contracts, live_contracts, backup: Path | None = None) -> list:
    """The install step for `reuse`: declarations the staged shared file has and the live one has
    not are added to the live shared file, and every live contract that declares one of them keeps
    a reference instead. Returns the contracts-relative paths written (backed up first)."""
    staged_contracts, live_contracts = Path(staged_contracts), Path(live_contracts)
    if not path(staged_contracts).is_file():
        return []
    staged = declarations(staged_contracts)
    live = declarations(live_contracts)
    new = {sid: s for sid, s in staged.items() if sid not in live}
    if not new:
        return []
    written = []

    def keep(p: Path) -> None:
        if backup is not None and p.exists():
            dst = Path(backup) / "contracts" / p.relative_to(live_contracts)
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(p.read_bytes())

    keep(path(live_contracts))
    write_declarations(live_contracts, new)
    written.append(f"{DIR}/{FILE}")
    for p in sorted(live_contracts.glob("*.yaml")):
        try:
            doc = yaml.safe_load(p.read_text())
        except yaml.YAMLError:
            continue
        ids = [s["id"] for s in (doc.get("sources") or []) if isinstance(s, dict) and not is_ref(s)
               and s.get("id") in new and comparable(s) == comparable(new[s["id"]])] if isinstance(doc, dict) else []
        if ids:
            keep(p)
            _write(p, with_references(p.read_text(), ids))
            written.append(p.name)
    return written
