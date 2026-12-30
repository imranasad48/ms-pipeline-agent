"""Friendly names and meanings: what a person calls each source, table and column.

A workspace can say, for every source, every ready-to-use table and every column of either: a short
name a person recognises and one line on what it means, plus one line on what a row is. They live
in ONE file of the contracts folder,

    <contracts>/shared/names.yaml
        sources:
          <source id>:
            name: Visits                              # short, one line
            meaning: Every visit a customer made.     # one line
            row: One row is one visit.                # one line
            columns:
              <column>: {name: Visit number, meaning: The number printed on the receipt.}
        tables:
          <ready-to-use table>:
            name: ...   meaning: ...   row: ...   columns: {...}

and are copied as descriptions into the workspace's dbt project (dbt/workspace.py), where a person
who opens the project reads them. A cleaned table is its source, typed: it takes the source's words.

WORDS ONLY. Nothing that loads, checks or detects reads this file: not the runtime, not the dbt
build (a run assembles its project without descriptions, and the workspace project's fingerprint is
taken before the descriptions are written), not detection, learning or healing. The file is beside
the contracts and not inside one because a contract's bytes are part of what decides whether a
table must be built again (runtime/incremental.py): a change of words must never be such a change.
tests/test_names.py proves it on a loaded workspace.

The words are proposed by the setup agent from the profile and the data and confirmed by a person;
what is saved is validated here (every id must be one the contracts declare, every text one short
line) and every change is logged with who made it (``names.log.jsonl`` beside the file).
"""
from __future__ import annotations

from .dashboard.ui.words import count as _count

import datetime as dt
import json
import re
from pathlib import Path

import yaml

DIR, FILE, LOG = "shared", "names.yaml", "names.log.jsonl"
NAME_MAX, LINE_MAX = 60, 240
ENTRY_KEYS = {"name", "meaning", "row", "columns"}
COLUMN_KEYS = {"name", "meaning"}
HEADER = ("# Friendly names and meanings of this workspace's sources, tables and columns (pipeline_agent/names.py).\n"
          "# Words only: nothing that loads, checks or detects reads this file. Change it with `pa names`.\n")


class NamesError(ValueError):
    """The names (or a change to them) are not valid; the messages say what and why."""

    def __init__(self, errors: list):
        self.errors = list(errors)
        super().__init__("; ".join(self.errors))


def path(contracts_dir) -> Path:
    return Path(contracts_dir) / DIR / FILE


def log_file(contracts_dir) -> Path:
    return Path(contracts_dir) / DIR / LOG


def _line(v) -> str:
    return re.sub(r"\s+", " ", str(v or "")).strip()


class Names:
    """The names of a workspace, read once. Every method answers "" when nothing is said."""

    def __init__(self, doc: dict | None = None):
        doc = doc if isinstance(doc, dict) else {}
        self.sources = {str(k): v for k, v in (doc.get("sources") or {}).items() if isinstance(v, dict)} \
            if isinstance(doc.get("sources"), dict) else {}
        self.tables = {str(k): v for k, v in (doc.get("tables") or {}).items() if isinstance(v, dict)} \
            if isinstance(doc.get("tables"), dict) else {}

    def __bool__(self) -> bool:
        return bool(self.sources or self.tables)

    def doc(self) -> dict:
        return {"sources": self.sources, "tables": self.tables}

    def _entry(self, kind: str, ident) -> dict:
        return (self.sources if kind == "source" else self.tables).get(str(ident)) or {}

    def name(self, kind: str, ident) -> str:
        if kind == "source" and str(ident).startswith("pipeline."):      # a finding about how a table is built
            kind, ident = "table", str(ident).removeprefix("pipeline.")
        return _line(self._entry(kind, ident).get("name"))

    def meaning(self, kind: str, ident) -> str:
        return _line(self._entry(kind, ident).get("meaning"))

    def row(self, kind: str, ident) -> str:
        return _line(self._entry(kind, ident).get("row"))

    def _column(self, kind: str, ident, column) -> dict:
        cols = self._entry(kind, ident).get("columns")
        c = cols.get(str(column)) if isinstance(cols, dict) else None
        return c if isinstance(c, dict) else {}

    def column(self, kind: str, ident, column) -> str:
        return _line(self._column(kind, ident, column).get("name"))

    def column_meaning(self, kind: str, ident, column) -> str:
        return _line(self._column(kind, ident, column).get("meaning"))

    def column_anywhere(self, column, sources=(), tables=()) -> str:
        """The name of a column that is only known by its id: the one the named sources and tables
        (else every one) agree on; "" when they give none or disagree."""
        found = {self.column("source", s, column) for s in (sources or self.sources)} | \
                {self.column("table", t, column) for t in (tables or (() if sources else self.tables))}
        found.discard("")
        return found.pop() if len(found) == 1 else ""


LAYER_WORDS = {"raw": "as delivered", "cleaned": "cleaned"}


def watched(names, key: str) -> str:
    """What a table the warehouse checks watch is called (their name of it: a ready-to-use table's own,
    ``raw.<source>`` and ``cleaned.<source>`` for the tables kept of a source): the friendly name, and
    for a table of a source which one it is: "Shipment events (as delivered)"."""
    from .dashboard.ui import words as W
    key = str(key or "").removeprefix("table.")
    layer, _, rest = key.partition(".")
    if rest and layer in LAYER_WORDS:
        return f"{W.name(rest, names.name('source', rest) if names else '')} ({LAYER_WORDS[layer]})"
    return W.name(key, names.name("table", key) if names else "")


def reword(names, text: str, kind: str | None = None, ident: str | None = None) -> str:
    """A sentence written with ids (a check's description, a finding's detail), said with the
    workspace's names: an id that can only be an id (it has an underscore) and that names a column
    of ``ident`` (else a column every source and table agree on), a source or a table is replaced by
    its friendly name. Anything else is left as it is."""
    if not names or not text:
        return text

    def swap(m):
        word = m.group(0)
        found = (names.column(kind, ident, word) if kind and ident else "") or names.name("table", word) \
            or names.name("source", word) or names.column_anywhere(word)
        if not found:
            return word
        start = m.start() == 0 or text[:m.start()].rstrip().endswith((".", ":", "(", "“"))
        return found if start or not found[:1].isupper() or found[:2].isupper() else found[:1].lower() + found[1:]
    return re.sub(r"(?<![\w.`])[A-Za-z][A-Za-z0-9]*_[A-Za-z0-9_]+(?![\w`])", swap, text)


def load(contracts_dir) -> Names:
    """The workspace's names; empty when there is no file or it cannot be read (a page then shows
    the ids as words, as before)."""
    try:
        doc = yaml.safe_load(path(contracts_dir).read_text())
    except (OSError, yaml.YAMLError):
        return Names()
    return Names(doc)


# ------------------------------------------------------------------ what the contracts declare
def table_of(ws, pipeline_id: str) -> str:
    """The table a pipeline loads, as a person calls it ("Stock by batch"): its friendly name, else its id."""
    from .contracts import shared as SH
    try:
        table = str(SH.load(Path(ws.contracts) / f"{pipeline_id}.yaml")["destination"]["table"])
    except Exception:                                    # noqa: BLE001  (a contract that cannot be read: its id)
        return pipeline_id
    try:
        return load(ws.contracts).name("table", table) or table
    except NamesError:
        return table


def declared(contracts_dir) -> dict:
    """{"sources": {id: set(columns)}, "tables": {table: set(columns) | None}} from the contracts.
    A table's columns are known when its contract has a check that lists them; None otherwise."""
    from .contracts import kinds as K
    from .contracts import shared as SH
    sources, tables = {}, {}
    for p in sorted(Path(contracts_dir).glob("*.yaml")):
        try:
            raw = SH.load(p)
        except (OSError, yaml.YAMLError):
            continue
        if not isinstance(raw, dict):
            continue
        for s in raw.get("sources") or []:
            if isinstance(s, dict) and s.get("id"):
                cols = sources.setdefault(str(s["id"]), set())
                cols |= {str(c) for c in (s.get("expected_schema") or {})}
                cols |= {str(c) for c in (s.get("optional_columns") or [])}
        dest = raw.get("destination") if isinstance(raw.get("destination"), dict) else {}
        for t in K.tables(raw)[K.READY]:
            tables.setdefault(str(t), None)
        if dest.get("table"):
            listed = [c for c in raw.get("validation_checks") or [] if isinstance(c, dict) and c.get("type") == "columns"
                      and isinstance((c.get("params") or {}).get("columns"), list)]
            if listed:
                cols = {str(c) for c in listed[0]["params"]["columns"]}
                if dest.get("load_time_column"):
                    cols.add(str(dest["load_time_column"]))
                tables[str(dest["table"])] = cols
    return {"sources": sources, "tables": tables}


def _text(errors: list, where: str, value, limit: int, required: bool = False) -> None:
    if value is None:
        if required:
            errors.append(f"{where}: is missing")
        return
    if not isinstance(value, str):
        errors.append(f"{where}: must be text, not {type(value).__name__}")
        return
    if "\n" in value or "\r" in value:
        errors.append(f"{where}: must be one line")
    elif not value.strip():
        errors.append(f"{where}: is empty")
    elif len(value.strip()) > limit:
        errors.append(f"{where}: is {len(value.strip())} characters long; the limit is {limit}")
    elif re.search(r"[\x00-\x1f<>]", value):
        errors.append(f"{where}: holds a character a name cannot have")


def validate(doc, contracts_dir=None, known: dict | None = None) -> list:
    """Why this is not a valid names document ([] = it is). ``known``: what the contracts declare
    (``declared``); without it and without a contracts folder only the shape is checked."""
    e: list = []
    if doc is None:
        return e
    if not isinstance(doc, dict):
        return ["the names must be a mapping with `sources` and `tables`"]
    for k in sorted(set(doc) - {"sources", "tables"}, key=str):
        e.append(f"unknown field {k!r} (allowed: sources, tables)")
    if known is None and contracts_dir is not None:
        known = declared(contracts_dir)
    for section, what in (("sources", "source"), ("tables", "table")):
        entries = doc.get(section)
        if entries is None:
            continue
        if not isinstance(entries, dict):
            e.append(f"{section}: must be a mapping of {what} id to its words")
            continue
        seen: dict = {}
        for ident, entry in entries.items():
            where = f"{section}.{ident}"
            if not isinstance(entry, dict):
                e.append(f"{where}: must be a mapping (name, meaning, row, columns)")
                continue
            for k in sorted(set(entry) - ENTRY_KEYS, key=str):
                e.append(f"{where}: unknown field {k!r} (allowed: {', '.join(sorted(ENTRY_KEYS))})")
            have = (known or {}).get(section)
            if known is not None and str(ident) not in have:
                e.append(f"{where}: no contract declares a {what} with this id")
            _text(e, f"{where}.name", entry.get("name"), NAME_MAX)
            _text(e, f"{where}.meaning", entry.get("meaning"), LINE_MAX)
            _text(e, f"{where}.row", entry.get("row"), LINE_MAX)
            n = _line(entry.get("name")).lower() if isinstance(entry.get("name"), str) else ""
            if n and n in seen:
                e.append(f"{where}.name: {entry['name']!r} is also the name of {seen[n]}: two {what}s a person could "
                         "not tell apart")
            elif n:
                seen[n] = str(ident)
            cols = entry.get("columns")
            if cols is None:
                continue
            if not isinstance(cols, dict):
                e.append(f"{where}.columns: must be a mapping of column to its words")
                continue
            allowed = (have or {}).get(str(ident)) if known is not None else None
            for col, c in cols.items():
                cw = f"{where}.columns.{col}"
                if not isinstance(c, dict):
                    e.append(f"{cw}: must be a mapping (name, meaning)")
                    continue
                for k in sorted(set(c) - COLUMN_KEYS, key=str):
                    e.append(f"{cw}: unknown field {k!r} (allowed: {', '.join(sorted(COLUMN_KEYS))})")
                if allowed is not None and str(col) not in allowed:
                    e.append(f"{cw}: the {what} has no column with this id")
                elif not str(col).strip():         # any name a delivery can give a column is one, whatever its signs
                    e.append(f"{cw}: a column without an id")
                _text(e, f"{cw}.name", c.get("name"), NAME_MAX)
                _text(e, f"{cw}.meaning", c.get("meaning"), LINE_MAX)
    return e


def _clean(doc: dict) -> dict:
    """The document as it is written: every text one trimmed line, empty entries left out, ids in
    the order given."""
    out: dict = {}
    for section in ("sources", "tables"):
        sec = {}
        for ident, entry in ((doc or {}).get(section) or {}).items():
            x = {k: _line(entry[k]) for k in ("name", "meaning", "row") if _line(entry.get(k))}
            cols = {str(c): {k: _line(v[k]) for k in ("name", "meaning") if _line(v.get(k))}
                    for c, v in (entry.get("columns") or {}).items()}
            cols = {c: v for c, v in cols.items() if v}
            if cols:
                x["columns"] = cols
            if x:
                sec[str(ident)] = x
        if sec:
            out[section] = sec
    return out


def table_called(ws, pipeline_id: str) -> str:
    """What the table of a pipeline is called: the workspace's name for it, on every page (brief X7: the
    switching screen made "Stock count check" of the pipeline's id where the workspace says "Weekly count check")."""
    from .contracts import shared as SH
    from .dashboard.ui import words as W
    table = str(pipeline_id)
    try:
        table = str((SH.load(Path(ws.contracts) / f"{pipeline_id}.yaml").get("destination") or {}).get("table") or table)
    except Exception:                                      # noqa: BLE001  (no contract: the id is all there is)
        pass
    return W.name(table, load(ws.contracts).name("table", table))


def only_missing(doc: dict, current: dict) -> dict:
    """Of the proposed names, those of what has no name yet: a name a person confirmed is never offered again."""
    out: dict = {}
    for section in ("sources", "tables"):
        for ident, entry in ((doc or {}).get(section) or {}).items():
            if not (((current or {}).get(section) or {}).get(ident) or {}).get("name"):
                out.setdefault(section, {})[ident] = entry
    return out


def merged(old: dict, new: dict) -> dict:
    """``old`` with everything ``new`` says put over it (an entry or column ``new`` does not name
    keeps its words)."""
    out = _clean(old or {})
    for section in ("sources", "tables"):
        for ident, entry in ((new or {}).get(section) or {}).items():
            cur = out.setdefault(section, {}).setdefault(str(ident), {})
            for k in ("name", "meaning", "row"):
                if entry.get(k) is not None:
                    cur[k] = entry[k]
            for c, v in (entry.get("columns") or {}).items():
                cc = cur.setdefault("columns", {}).setdefault(str(c), {})
                cc.update({k: v[k] for k in ("name", "meaning") if isinstance(v, dict) and v.get(k) is not None})
    return out


def pruned(doc: dict, known: dict) -> tuple[dict, list]:
    """``doc`` without what the contracts do not declare, and what was left out (in words). Used
    when proposed words are applied after a build: a proposal may name a column the built table
    does not have."""
    out, dropped = {}, []
    for section, what in (("sources", "source"), ("tables", "table")):
        for ident, entry in ((doc or {}).get(section) or {}).items():
            if str(ident) not in known[section]:
                dropped.append(f"the {what} {ident}")
                continue
            allowed = known[section][str(ident)]
            x = {k: v for k, v in entry.items() if k != "columns"}
            cols = {c: v for c, v in (entry.get("columns") or {}).items() if allowed is None or str(c) in allowed}
            dropped += [f"the column {c} of {ident}" for c in (entry.get("columns") or {}) if c not in cols]
            if cols:
                x["columns"] = cols
            out.setdefault(section, {})[str(ident)] = x
    return out, dropped


def save(contracts_dir, doc: dict, decided: dict, what: str = "") -> Names:
    """Validate against the contracts and write the whole document; NamesError when it is not valid
    (nothing is written then). ``decided``: who, through what, when (healing.proposals.decision_record)."""
    doc = _clean(doc)
    errors = validate(doc, contracts_dir)
    if errors:
        raise NamesError(errors)
    p = path(contracts_dir)
    p.parent.mkdir(parents=True, exist_ok=True)
    before = load(contracts_dir).doc() if p.is_file() else {}
    text = HEADER + yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=110)
    tmp = p.with_suffix(".yaml.tmp")
    tmp.write_text(text)
    tmp.replace(p)
    from . import installs as INS
    INS.note(Path(contracts_dir).parent, [p])
    n = counts(doc)
    rec = {"at": decided.get("decided_at") or dt.datetime.now().isoformat(timespec="seconds"),
           "by": decided.get("decided_by") or "", "via": decided.get("decided_via") or "",
           "change": what or (f"names and meanings saved: {_count(n['sources'], 'source')}, {_count(n['tables'], 'table')}, "
                              f"{_count(n['columns'], 'column')}"),
           "changed": changed(before, doc)}
    with open(log_file(contracts_dir), "a") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return Names(doc)


def counts(doc: dict) -> dict:
    s, t = (doc or {}).get("sources") or {}, (doc or {}).get("tables") or {}
    return {"sources": len(s), "tables": len(t),
            "columns": sum(len(x.get("columns") or {}) for x in [*s.values(), *t.values()])}


def changed(before: dict, after: dict) -> int:
    """How many words differ between two documents (entries and columns counted one by one)."""
    def flat(d):
        out = {}
        for section in ("sources", "tables"):
            for ident, entry in ((d or {}).get(section) or {}).items():
                for k in ("name", "meaning", "row"):
                    if entry.get(k):
                        out[(section, ident, "", k)] = entry[k]
                for c, v in (entry.get("columns") or {}).items():
                    for k in ("name", "meaning"):
                        if (v or {}).get(k):
                            out[(section, ident, c, k)] = v[k]
        return out
    a, b = flat(before), flat(after)
    return sum(1 for k in set(a) | set(b) if a.get(k) != b.get(k))


def history(contracts_dir) -> list:
    """Every change, newest first."""
    out = []
    try:
        for ln in log_file(contracts_dir).read_text().splitlines():
            if ln.strip():
                out.append(json.loads(ln))
    except (OSError, ValueError):
        pass
    return out[::-1]


# ------------------------------------------------------------------ the dbt project's descriptions
def _desc(*parts) -> str:
    return " ".join(p if p.endswith((".", "!", "?")) else p + "." for p in (_line(x) for x in parts) if p)


def describe_project(project, names: Names) -> int:
    """Write the names and meanings into a dbt project's property files as descriptions (sources,
    cleaned models, ready models and their columns). Returns how many descriptions were written.
    Called only on the workspace's own project, after its fingerprint was taken: a description is
    not part of what a build depends on."""
    project = Path(project)
    n = 0

    def columns(kind, ident, have=None) -> list:
        out = []
        for c in ((names.sources if kind == "source" else names.tables).get(ident) or {}).get("columns") or {}:
            d = _desc(names.column(kind, ident, c), names.column_meaning(kind, ident, c))
            if d and (have is None or c in have):
                out.append({"name": str(c), "description": d})
        return out

    def rewrite(f: Path, kind: str, strip: str = "", section: str = "models") -> None:
        nonlocal n
        try:
            text = f.read_text()
            doc = yaml.safe_load(text)
        except (OSError, yaml.YAMLError):
            return
        entries = (doc.get(section) or []) if section == "models" else \
            [t for s in doc.get("sources") or [] for t in s.get("tables") or []]
        hit = False
        for m in entries:
            ident = str(m.get("name") or "")
            ident = ident[len(strip):] if strip and ident.startswith(strip) else ident
            d = _desc(names.name(kind, ident), names.meaning(kind, ident), names.row(kind, ident))
            cols = columns(kind, ident)
            if d:
                m["description"] = d
            if cols:
                m["columns"] = cols
            if d or cols:
                hit = True
                n += bool(d) + len(cols)
        if hit:
            head = text.split("\n", 1)[0] + "\n" if text.startswith("#") else ""
            f.write_text(head + yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=110))

    rewrite(project / "models" / "raw" / "sources.yml", "source", section="sources")
    rewrite(project / "models" / "cleaned" / "cleaned.yml", "source", strip="cleaned_")
    for f in sorted((project / "models" / "ready").glob("*/*.yml")):
        rewrite(f, "table")
    return n
