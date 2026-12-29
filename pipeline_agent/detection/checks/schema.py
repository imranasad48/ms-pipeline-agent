"""Schema family: missing_column / new_column / renamed / type_change / column_order."""
from __future__ import annotations

import re
from collections import defaultdict
from difflib import SequenceMatcher

from ..config import resolve_severity
from ..incidents import Finding
from ..manifest import SourceSpec
from ..readers import FileProfile, value_conforms
from .context import Context
from .not_run import needs


def _norm(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", name.lower())


BY_NAME, BY_CONTENT, BY_LIKENESS, BY_POSITION = "name", "content", "likeness", "position"
PAIRED = {BY_NAME: "the names are the same but for capitals and separators",
          BY_CONTENT: "the new column holds the values the old one held",
          BY_LIKENESS: "the names are alike",
          BY_POSITION: "only by its place in the file: the names and the values do not say it"}


def pair_renames(spec: SourceSpec, prof: FileProfile, missing: list, new: list,
                 min_sim: float, earlier=None, cfg: dict | None = None) -> dict:
    """Match missing columns to new ones that look like renames: {old: (new, the rule that paired them)}.

    The rules in their order, each on what the earlier ones left (brief X8, C3): the same name but for
    capitals and separators; the same content (``earlier(column)``: the values the old column held in the
    file before, asked only when needed); a similar name; and only then the same position in the header.
    In every rule the values of the new column must fit the old column's type."""
    need = {"rename_min_values": 5, "rename_min_shared": 0.5, "rename_clear_by": 0.2, **(cfg or {})}
    exp_cols = list(spec.expected_schema)
    pairs, used = {}, set()
    vals = {n: [r.get(n) for r in prof.records if r.get(n) not in (None, "")] for n in new}
    fits = {(m, n) for m in missing for n in new if all(value_conforms(v, spec.expected_schema[m]) for v in vals[n])}

    def take(scored, rule):
        for _, m, n in sorted(scored, key=lambda t: (-t[0], t[1], t[2])):
            if m not in pairs and n not in used:
                pairs[m] = (n, rule)
                used.add(n)

    def left():
        return [(m, n) for m in missing if m not in pairs for n in new if n not in used and (m, n) in fits]
    take([(1, m, n) for m, n in left() if _norm(m) and _norm(m) == _norm(n)], BY_NAME)
    if earlier is not None and left():
        old = {m: {str(v).strip() for v in earlier(m)} for m in {m for m, _ in left()}}
        scored = []
        for m, n in left():
            now = {str(v).strip() for v in vals[n]}
            # few different values (a flag, a count of 0 and 1) are held by many columns: they say nothing
            if min(len(now), len(old[m])) >= need["rename_min_values"]:
                share = len(now & old[m]) / min(len(now), len(old[m]))
                if share >= need["rename_min_shared"]:
                    scored.append((share, m, n))
        best = lambda i, k: sorted((x[0] for x in scored if x[i] == k), reverse=True)[:2]      # noqa: E731
        clear = lambda i, k: len(best(i, k)) < 2 or best(i, k)[0] >= best(i, k)[1] + need["rename_clear_by"]       # noqa: E731
        take([x for x in scored if clear(1, x[1]) and clear(2, x[2])], BY_CONTENT)       # never one of two equally good
    take([(sim, m, n) for m, n in left() if (sim := SequenceMatcher(None, _norm(m), _norm(n)).ratio()) >= min_sim],
         BY_LIKENESS)
    take([(1, m, n) for m, n in left() if n in prof.columns and prof.columns.index(n) == exp_cols.index(m)], BY_POSITION)
    return pairs


def _earlier_values(spec: SourceSpec, prof: FileProfile, ctx: Context):
    """earlier(column) -> the values the column held in the newest file before this one that has it."""
    from .. import schedule as SC
    from ..readers import cached_profile
    found: dict = {}

    def earlier(column: str) -> list:
        if "file" not in found:
            found["file"] = None
            try:
                rels = [rel for rel, _ in SC.listing(spec, ctx.data_root, ctx.cache)]
            except Exception:                                      # noqa: BLE001  (then content says nothing)
                rels = []
            for rel in sorted((r for r in rels if r < prof.rel), reverse=True)[:ctx.cfg(spec)["schema"].get("rename_look_back", 3)]:
                p = cached_profile(SC._slot(spec, ctx.data_root, rel, None, None), spec,
                                   ctx.cfg(spec)["nulls"]["null_tokens"], ctx.cache)
                if p.readable and p.records:
                    found["file"] = p
                    break
        p = found["file"]
        return [r.get(column) for r in p.records if r.get(column) not in (None, "")] if p else []
    return earlier


LAYOUT_KINDS = ("schema.column_order", "schema.header_row_shift", "schema.sheet_renamed")


def expected_layout(spec: SourceSpec, prof: FileProfile, ctx: Context) -> dict:
    """How the file should be laid out: as the newest delivery before it whose layout was approved (normal.py,
    ``schema.layout``), else as the contract describes it. {"order", "header_row", "sheet", "since"}."""
    from .. import schedule as SC
    from ..readers import cached_profile
    from ..watch import period_key
    out = {"order": list(spec.expected_schema), "header_row": spec.header_row, "sheet": spec.sheet, "since": None}
    said = ((ctx.config.get("accepted") or {}).get(spec.source_id) or {}).get("schema.layout") or {}
    day = {rel: per.day for rel, per in SC.listing(spec, ctx.data_root, ctx.cache)}.get(prof.rel) if said and spec.dated else None
    mine = period_key(spec, day) if day is not None else None
    for rel, (period, _) in sorted(said.items(), key=lambda x: str(x[1][0]), reverse=True):
        if rel == prof.rel or (mine is not None and str(period) > str(mine)):
            continue          # the delivery that changed is told for itself, once; a file before it is judged by what was so then
        p = cached_profile(SC._slot(spec, ctx.data_root, rel, None, None), spec,
                                                        ctx.cfg(spec)["nulls"]["null_tokens"], ctx.cache)
        if p.readable and p.columns:
            return {"order": [c for c in p.columns if c in spec.expected_schema], "since": period,
                    "header_row": p.header_row if spec.header_row else None,
                    "sheet": (p.sheet_names if spec.sheet and spec.sheet not in p.sheet_names else spec.sheet)}
    return out


def _row_rule(check_id: str, kind: str) -> dict | None:
    """The row rule (contracts/rowrules.py) of a schema finding, where one describes it."""
    if kind == "schema.corrupt_line":
        return {"rule": "unparseable"}
    if kind == "schema.new_column":
        return {"rule": "extra_column", "column": check_id.split(":", 1)[1]}
    if kind in LAYOUT_KINDS:
        return {"rule": "layout"}
    return None


def check_schema(spec: SourceSpec, profiles: list[FileProfile], ctx: Context) -> list[Finding]:
    """Compare each readable file's header/types to the manifest's expected_schema."""
    cfg = ctx.cfg(spec)
    exp = list(spec.expected_schema)
    uses = needs(spec)             # column -> the checks that cannot run without it
    hits = defaultdict(dict)       # check_id -> {file: detail}
    meta = {}                      # check_id -> (kind, is_key, expected)

    def hit(check_id, kind, is_key, rel, detail, expected):
        hits[check_id][rel] = detail
        meta[check_id] = (kind, is_key, expected)

    for p in profiles:
        if not p.readable or not p.columns:
            continue          # unreadable files are the freshness family's problem
        ctx.stats.evaluate("schema.header")
        if p.corrupt_lines:
            hit("schema.corrupt_line", "schema.corrupt_line", False, p.rel,
                {"corrupt_lines": len(p.corrupt_lines), "of": p.row_count + len(p.corrupt_lines),
                 "first_line_numbers": p.corrupt_lines[:10], "line_numbers": list(p.corrupt_lines)}, {"corrupt_lines": 0})
        layout = expected_layout(spec, p, ctx)
        if spec.format == "xlsx":
            if spec.sheet and spec.sheet not in p.sheet_names and p.sheet_names != layout["sheet"]:
                hit("schema.sheet_renamed", "schema.sheet_renamed", False, p.rel,
                    {"sheets": p.sheet_names}, {"sheet": layout["sheet"]})
            if spec.header_row and p.header_row != layout["header_row"]:
                hit("schema.header_row_shift", "schema.header_row_shift", False, p.rel,
                    {"header_row": p.header_row}, {"header_row": layout["header_row"]})
        obs = p.columns                     # under their declared names (readers.by_declared_names)
        missing = [c for c in exp if c not in obs]
        new = [c for c in obs if c not in spec.expected_schema]
        paired = pair_renames(spec, p, missing, new, cfg["schema"]["rename_min_name_similarity"],
                              _earlier_values(spec, p, ctx) if missing and new else None, cfg["schema"])
        renames = {old: nw for old, (nw, _) in paired.items()}
        for old, (nw, rule) in paired.items():
            hit(f"schema.renamed:{old}->{nw}", "schema.renamed", old in spec.key_columns,
                p.rel, {"column": nw, "paired_by": rule, "why": PAIRED[rule],
                        **({"checks_not_run": uses[old]} if old in uses else {})}, {"column": old})
        for c in missing:
            if c not in renames:
                hit(f"schema.missing_column:{c}", "schema.missing_column",
                    c in spec.key_columns, p.rel, {"present": False, **({"checks_not_run": uses[c]} if c in uses else {})},
                    {"present": True})
        renamed_new = set(renames.values())
        for c in new:
            if c not in renamed_new:
                hit(f"schema.new_column:{c}", "schema.new_column", False, p.rel,
                    {"present": True}, {"present": False})
        if spec.format != "json" and not renames:       # JSON object key order is not a contract
            common_exp = [c for c in layout["order"] if c in obs]
            common_obs = [c for c in obs if c in common_exp]
            if common_exp != common_obs:
                hit("schema.column_order", "schema.column_order", False, p.rel,
                    {"order": common_obs}, {"order": common_exp})
        tol = cfg["schema"]["type_bad_rate_tolerance"]
        for c, b in p.bad_values.items():
            if c in renames or b["non_null"] == 0:
                continue
            ctx.stats.evaluate("schema.type_change")
            if b["bad"] / b["non_null"] > tol:
                fmt = spec.formats.get(c)
                hit(f"schema.type_change:{c}", "schema.type_change", c in spec.key_columns,
                    p.rel, {"bad_values": b["bad"], "non_null": b["non_null"],
                            "examples": b["examples"], "shapes": b.get("shapes", []), "texts": b.get("texts")},
                    {"dtype": spec.expected_schema[c], **({"format": fmt} if fmt else {})})

    findings = []
    for check_id, per_file in sorted(hits.items()):
        kind, is_key, expected = meta[check_id]
        ctx.stats.fire(check_id)
        findings.append(Finding(
            spec.source_id, check_id, "schema", resolve_severity(cfg, kind, is_key),
            {"column_contract": expected},
            {"files_affected": len(per_file), "per_file": per_file,
             **({"columns_delivered": sorted({str(c) for p in profiles if p.rel in per_file for c in p.delivered or p.columns})}
                if kind == "schema.new_column" else {}),
             **({"row_rule": rule} if (rule := _row_rule(check_id, kind)) else {})}, list(per_file)))
    return findings
