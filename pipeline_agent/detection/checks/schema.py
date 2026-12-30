"""Schema family: missing_column / new_column / columns_changed (both in one file) / type_change / column_order."""
from __future__ import annotations

from collections import defaultdict

from ..config import resolve_severity
from ..incidents import Finding
from ..manifest import SourceSpec
from ..readers import SHAPES_KEPT, FileProfile, say_shape, value_conforms
from .context import Context
from ..status import column_learned
from .not_run import needs


CHANGED = "schema.columns_changed"


def facts(spec: SourceSpec, prof: FileProfile, gone: list, new: list, earlier=None, cfg: dict | None = None) -> dict:
    """What a file with columns gone AND new ones shows: the names, and how much of the content the columns share
    (brief AC, stage 5). Facts only: which column became which, and why, is not said here, because no rule can
    know it. The agent proposes it, the trial tests it, a person decides.

    ``earlier(column)``: the values the gone column held in the newest file that has it. A pair is listed when at
    least ``rename_min_values`` different values stand on both sides (a flag of 0 and 1 is held by many columns)
    and some are the same."""
    least = (cfg or {}).get("rename_min_values", 5)
    out = {"gone": list(gone), "new": list(new), "columns": len(prof.columns), "rows": prof.row_count}
    if earlier is None:
        return out
    now = {n: {str(v).strip() for r in prof.records if (v := r.get(n)) not in (None, "")} for n in new}
    shares = []
    for g in gone:
        had = {str(v).strip() for v in earlier(g)}
        for n in new:
            of = min(len(had), len(now[n]))
            same = len(had & now[n])
            if of >= least and same:
                shares.append({"gone": g, "new": n, "same": same, "of": of})
    shares.sort(key=lambda x: (-x["same"] / x["of"], x["gone"], x["new"]))
    if shares:
        out["share_values"] = shares[:cfg.get("shares_named", 40) if cfg else 40]
    return out


def said_of_columns(ctx: Context, spec: SourceSpec) -> tuple:
    """(columns a file may lack, delivered columns that are known, the two together as one answer said them): what
    every pipeline that reads the source accepts by its contract, and what somebody answered."""
    from .. import kinds as KD
    said = (ctx.config.get("columns_said") or {}).get(spec.source_id) or {}
    lack, know, together = set(said.get("optional") or ()), set(said.get("ignored") or ()), set()
    for r in KD.answers(ctx.config, spec.source_id, None):
        kind, _, col = r["check_id"].partition(":")
        if kind == "schema.missing_column":
            lack.add(col)
        elif kind == "schema.new_column":
            know.add(col)
        elif kind == CHANGED:
            lack |= set((r.get("fine") or {}).get("gone") or ())
            know |= set((r.get("fine") or {}).get("new") or ())
            together |= set((r.get("fine") or {}).get("gone") or ()) | set((r.get("fine") or {}).get("new") or ())
    return lack, know, together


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


def _not_nested(p: FileProfile, col: str, b: dict) -> dict:
    """What does not fit a column that has always held nested values: whatever is not nested."""
    others = [v for r in p.records if (v := r.get(col)) not in (None, "") and not isinstance(v, (dict, list))]
    shapes, texts = set(), set()
    for v in others:
        say_shape(shapes, texts, v)
    return {"bad": b["non_null"] - b.get("nested", 0), "non_null": b["non_null"], "shapes": sorted(shapes),
            "texts": sorted(texts) if len(texts) <= SHAPES_KEPT else None,
            "examples": list(dict.fromkeys(repr(v)[:40] for v in others[:50]))[:3]}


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
        new = [c for c in obs if c not in spec.expected_schema and not column_learned(ctx.cfg(spec), spec, "beside", c)[0]]
        lack, know, answered = said_of_columns(ctx, spec)
        gone, came = [c for c in missing if c not in lack], [c for c in new if c not in know]
        both = bool(gone and came)
        if both:                            # one change of layout is one finding, whatever number of columns
            not_run = {c: uses[c] for c in gone if c in uses}
            hit(CHANGED, CHANGED, any(c in spec.key_columns for c in gone), p.rel,
                {**facts(spec, p, gone, came, _earlier_values(spec, p, ctx), cfg["schema"]),
                 **({"checks_not_run": not_run} if not_run else {})}, {"columns": exp})
        for c in missing:
            if c not in answered and not (both and c in gone):
                hit(f"schema.missing_column:{c}", "schema.missing_column",
                    c in spec.key_columns, p.rel, {"present": False, **({"checks_not_run": uses[c]} if c in uses else {})},
                    {"present": True})
        for c in new:
            if c not in answered and not (both and c in came):
                hit(f"schema.new_column:{c}", "schema.new_column", False, p.rel,
                    {"present": True}, {"present": False})
        if spec.format != "json" and not both:       # JSON object key order is not a contract
            common_exp = [c for c in layout["order"] if c in obs]
            common_obs = [c for c in obs if c in common_exp]
            if common_exp != common_obs:
                hit("schema.column_order", "schema.column_order", False, p.rel,
                    {"order": common_obs}, {"order": common_exp})
        tol = cfg["schema"]["type_bad_rate_tolerance"]
        for c, b in p.bad_values.items():
            if b["non_null"] == 0:
                continue
            ctx.stats.evaluate("schema.type_change")
            if spec.expected_schema[c] == "string" and column_learned(ctx.cfg(spec), spec, "nested", c)[0]:
                b = _not_nested(p, c, b)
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
