"""What every kind of check promises (docs/checks.md). A kind of finding exists only as an entry of ``KINDS``, and
every entry answers the same questions:

    needs       what the check has to have, in words
    can_run     (state, reason) for one source: active, warming up or not applicable (detection/status.py)
    expects     what the check expects of a source or a column now, and where that comes from: the contract, what
                was learned, an owner's answer, or an approved change
    bound       what "this is fine" about a finding covers, taken from the finding itself: named values, a share, a
                number of minutes, one file. Never more than was seen
    covers      does an answer cover what a later file shows
    says        the answer as a sentence, for the Rules page (where it can be taken back)
    after       what an approved change makes of it (``EXPECTED``, ``CONTRACT``, ``UNCHANGED``)
    no_answer   for the kinds no answer can make right: why, and when such a finding is over

HOW AN ANSWER TAKES EFFECT. It is written down in ``policy/normal.jsonl`` (pipeline_agent/normal.py) with the
period it was given for, and holds for that period and the ones after it.
  * limits      (rows, empty values, usual ranges, repeated rows, padding): the limit itself reaches as far as
                the accepted delivery and no further (limits.py)
  * values      (references, allowed lists, how values are written): the accepted values join the known ones
                before the check is made (``values``)
  * the rest    (``heed``): what a file shows is left out of the finding when an answer covers it; what is
                worse, or different, is a finding as before
"""
from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass
from typing import Callable

EXPECTED, CONTRACT, UNCHANGED = "expected", "contract", "unchanged"
AFTER = {EXPECTED: "what the change was made for is expected in every later file",
         CONTRACT: "the contract says it from then on",
         UNCHANGED: "the check expects what it did before"}
LIMIT, VALUES, SEEN = "limit", "values", "seen"          # how an answer takes effect (module doc)


def _doc(f, name: str) -> dict:
    """``observed`` or ``expected`` of a finding: an object, a finding of a report, or a row of the record."""
    v = getattr(f, name, None) if not isinstance(f, dict) else f.get(name, f.get(f"{name}_json"))
    if isinstance(v, str):
        try:
            v = json.loads(v or "{}")
        except ValueError:
            v = {}
    return v or {}


def per_file(f) -> dict:
    d = _doc(f, "observed").get("per_file")
    return d if isinstance(d, dict) else {}


def _num(x) -> str:
    return f"{x:,.0f}" if float(x) == int(x) else f"{x:,.4f}".rstrip("0").rstrip(".")


def _pct(x) -> str:
    return f"{100 * x:.4g}%"


def _some(values, n: int = 5) -> str:
    xs = [str(v) for v in values]
    return ", ".join(xs[:n]) + (f" and {len(xs) - n:,} more" if len(xs) > n else "")


# ------------------------------------------------------------------ bounds taken from a finding
def _most(field, of=None, name="most") -> Callable:
    """The largest ``field`` (as a share of ``of``) any file shows."""
    def bound(f):
        xs = [d[field] / d[of] if of else d[field] for d in per_file(f).values()
              if isinstance(d.get(field), (int, float)) and (not of or d.get(of))]
        return {name: max(xs)} if xs else None
    return bound


def _within(field, of=None, name="most") -> Callable:
    def covers(d, b, _rel):
        v = d.get(field)
        return isinstance(v, (int, float)) and (not of or bool(d.get(of))) and (v / d[of] if of else v) <= b[name] + 1e-12
    return covers


def _same_file(f):
    shas = {rel: (d or {}).get("sha") for rel, d in per_file(f).items() if isinstance(d, dict)}
    return {"files": sorted(per_file(f)), "shas": sorted({s for s in shas.values() if s})}


def _is_same_file(d, b, rel):
    return d.get("sha") in b["shas"] if d.get("sha") else rel in b["files"]


def _values(f):
    rule = _doc(f, "observed").get("row_rule") or {}
    got = rule.get("values") if rule.get("rule") == "orphan" else list(rule.get("of") or ()) if rule.get("rule") == "variant" else None
    return {"values": sorted(got, key=str)} if got else None


def _shapes(f):
    shapes, texts, open_ = set(), set(), False
    for d in per_file(f).values():
        if "shapes" not in d:
            return None
        shapes |= set(d["shapes"])
        open_ = open_ or d.get("texts") is None
        texts |= set(d.get("texts") or ())
    return {"shapes": sorted(shapes), "texts": None if open_ else sorted(texts)}


def _shape_covered(d, b, _rel):
    if not set(d.get("shapes") or ["?"]) <= set(b["shapes"]):
        return False
    return b["texts"] is None or (d.get("texts") is not None and set(d["texts"]) <= set(b["texts"]))


def _silent(f):
    last = _doc(f, "observed").get("last_file_date")
    return {"last_file_date": last} if last else None


def _outside(f):
    d = per_file(f).values()
    if not d or any("minutes_before" not in x for x in d):
        return None
    return {"before": max(x["minutes_before"] for x in d), "after": max(x["minutes_after"] for x in d)}


def _gaps(f):
    out = {"minutes": 0, "absent": []}
    for d in per_file(f).values():
        for ent, g in (d.get("entities") or {}).items():
            if g.get("no_readings_all_period"):
                out["absent"].append(str(ent))
            out["minutes"] = max(out["minutes"], g.get("gap_minutes") or 0)
    out["absent"] = sorted(set(out["absent"]))
    return out if out["minutes"] or out["absent"] else None


def _gap_covered(d, b, _rel):
    return all(str(e) in b["absent"] if g.get("no_readings_all_period") else (g.get("gap_minutes") or 0) <= b["minutes"]
               for e, g in (d.get("entities") or {}).items())


def _runs(f):
    xs = [g.get("identical_readings_in_a_row") or 0 for d in per_file(f).values() for g in (d.get("entities") or {}).values()]
    return {"most": max(xs)} if xs else None


def _run_covered(d, b, _rel):
    return all((g.get("identical_readings_in_a_row") or 0) <= b["most"] for g in (d.get("entities") or {}).values())


def _content(f):
    same = sorted({x["content"] for x in per_file(f).values() if x.get("content")})
    return {"content": same} if same else None


def _mixes(f):
    xs = [d for d in per_file(f).values() if d.get("shares")]
    return {"shares": [d["shares"] for d in xs], "within": max(d.get("allowed") or 0.0 for d in xs)} if xs else None


def _mix_covered(d, b, _rel):
    from .checks.lasting import apart
    return bool(d.get("shares")) and any(apart(d["shares"], s) <= b["within"] for s in b["shares"])


def _mix_words(shares: dict) -> str:
    top = sorted(shares.items(), key=lambda kv: -kv[1])
    return ", ".join(f"{k} {100 * v:.0f}%" for k, v in top[:5]) + (f" and {len(top) - 5} more" if len(top) > 5 else "")


def _reasons(f):
    d = list(per_file(f).values())
    return {"why": sorted({x["why"] for x in d}), "checks": sorted({c for x in d for c in x["checks_not_run"]})} if d else None


def _reason_covered(d, b, _rel):
    return d.get("why") in b["why"] and set(d.get("checks_not_run") or ()) <= set(b["checks"])


def _declared(f):
    """A value outside a limit the contract states: how far outside. A learned limit moves by itself (limits.py)."""
    if "declared" not in str(_doc(f, "expected").get("derived_from") or ""):
        return {}
    d = list(per_file(f).values())
    if not d or any("lowest" not in x for x in d):
        return {}
    return {"lowest": min(x["lowest"] for x in d), "highest": max(x["highest"] for x in d)}


def _declared_covered(d, b, _rel):
    return "lowest" in b and "lowest" in d and d["lowest"] >= b["lowest"] and d["highest"] <= b["highest"]


def _always(_f):
    return {"fine": True}


def _yes(_d, _b, _rel):
    return True


def _both_sides(f):
    """The columns a file may lack and the ones it may bring, together: as they were seen."""
    files = per_file(f).values()
    return {k: sorted({c for d in files for c in d.get(k) or ()}) for k in ("gone", "new")}


# ------------------------------------------------------------------ the interface
@dataclass(frozen=True)
class Kind:
    name: str
    family: str                         # of detection/status.py; "" for a check on the system's own work
    needs: str
    after: str = UNCHANGED
    how: str = SEEN
    bound: Callable | None = None
    covers: Callable | None = None
    says: Callable | None = None        # (bound, column) -> sentence
    no_answer: str = ""
    retired: str = ""                   # no check raises it any more, and what is raised instead; old findings are answered
    itself: bool = False                # "nothing to change" of the agent, or of the comparison without one, is an
                                        # answer too; for every other kind only a person's word is

    def can_run(self, cfg: dict, spec, column: str = "", manifests=None) -> tuple:
        from . import status as ST
        if not self.family:
            return ST.ACTIVE, "made by the system about its own work"
        if self.family == "checks":
            return ST.ACTIVE, "looks at whether the other checks could be made"
        state, why = ST.source_status(cfg, spec, manifests).get(self.family, (ST.NA, "nothing declared"))
        kind = {"value_range": "value_ranges", "closed_sets": "closed_sets", "hygiene": "text_hygiene"}.get(self.family)
        if state == ST.ACTIVE and kind and column:
            entry, said = ST.column_learned(cfg, spec, kind, column)
            if entry is None and not (self.family == "value_range" and set(spec.ranges.get(column) or {}) - {"learn"}):
                return ST.WARMING, said
        return state, why

    def expects(self, cfg: dict, spec, column: str = "", answers=()) -> list:
        """[{"from": contract | learned | an owner's answer | an approved change, "what": words}]"""
        state, why = self.can_run(cfg, spec, column)
        out = [{"from": "the contract" if self.family in ("schema", "freshness", "out_of_order", "duplicates") or not self.family
                else "what was learned" if state == "active" else "nothing yet", "what": why}]
        for r in answers:
            out.append({"from": "an approved change" if "was approved" in str(r.get("how") or "") else "an answer",
                        "what": said(r)})
        return out


def _never(why: str) -> dict:
    return {"no_answer": why}


def _k(name, family, needs, **kw) -> tuple:
    return name, Kind(name, family, needs, **{"itself": kw.get("how") == LIMIT, **kw})


OWN_WORK = "it is about the system's own work, not about the data: it is over when "
_FILE = "the file, as the schedule expects it"
_ONE = dict(bound=_same_file, covers=_is_same_file)
_VALUE_WORDS = lambda b, c: f"These values of {c} are fine: {_some(b['values'], 20)}."       # noqa: E731

KINDS: dict = dict((
    # ---- arrival
    _k("freshness.missing_file", "freshness", _FILE, **_ONE,
       says=lambda b, c: "That this file did not come is fine. Every other day it is due as before."),
    _k("freshness.empty_file", "freshness", _FILE, bound=_always, covers=_yes,
       says=lambda b, c: "An empty file may come: it counts as a delivery without rows."),
    _k("freshness.truncated_file", "freshness", _FILE, **_ONE, says=lambda b, c: "This one file stays as it is. Any other file must be whole."),
    _k("freshness.unreadable_file", "freshness", _FILE, **_ONE, says=lambda b, c: "This one file stays as it is. Any other file must be readable."),
    _k("freshness.incomplete_file", "freshness", _FILE, **_ONE, says=lambda b, c: "This one file stays as it is. Any other file must be whole."),
    _k("freshness.late_file", "freshness", _FILE + ", and the time it is expected at", bound=_most("hours_late"),
       covers=_within("hours_late"), says=lambda b, c: f"A file may come up to {_num(b['most'])} hours after it is expected."),
    _k("freshness.silence", "freshness", "the longest time without a file the contract allows", bound=_silent,
       covers=lambda d, b, rel: d.get("last_file_date") == b["last_file_date"],
       says=lambda b, c: f"Nothing more has to come after {b['last_file_date']}. When a file comes, silence is told again."),
    # ---- layout
    _k("schema.missing_column", "schema", "the columns the contract declares", after=CONTRACT, bound=_always, covers=_yes,
       says=lambda b, c: f"A file may come without the column {c}."),
    _k("schema.columns_changed", "schema", "the columns the contract declares", after=CONTRACT, bound=_both_sides,
       covers=lambda d, b, rel: set(d.get("gone") or ()) <= set(b["gone"]) and set(d.get("new") or ()) <= set(b["new"]),
       says=lambda b, c: f"A file may come without {_some(b['gone'], 20)}, and with {_some(b['new'], 20)}, which no table uses."),
    _k("schema.renamed", "schema", "the columns the contract declares", after=CONTRACT, bound=_always, covers=_yes, retired="schema.columns_changed",
       says=lambda b, c: f"A file may have {c.split('->')[-1]} and not {c.split('->')[0]}."),
    _k("schema.new_column", "schema", "the columns the contract declares", after=CONTRACT, bound=_always, covers=_yes,
       says=lambda b, c: f"The column {c} is known. No table uses it."),
    _k("schema.type_change", "schema", "the type the contract declares for the column", after=EXPECTED, itself=True, bound=_shapes, covers=_shape_covered,
       says=lambda b, c: f"The column {c} may also hold " + (f"the text {_some(b['texts'])}" if b["texts"] and b["shapes"] == ["text"] else
                                                             " or ".join(b["shapes"])) + "."),
    _k("schema.column_order", "schema", "the order the contract declares", after=EXPECTED, how=LIMIT),
    _k("schema.header_row_shift", "schema", "the row the contract names for the header", after=EXPECTED, how=LIMIT),
    _k("schema.sheet_renamed", "schema", "the sheet the contract names", after=EXPECTED, how=LIMIT),
    _k("schema.corrupt_line", "schema", "lines that can be read one by one", bound=_most("corrupt_lines", "of"),
       covers=_within("corrupt_lines", "of"), says=lambda b, c: f"Up to {_pct(b['most'])} of a file's lines may be unreadable."),
    # ---- amounts: the limit itself moves
    _k("volume.row_count", "volume", "the row counts of earlier deliveries", how=LIMIT),
    _k("nulls.spike", "nulls", "the share of empty values in earlier deliveries", how=LIMIT),
    _k("value_range.out_of_bounds", "value_range", "the values of earlier deliveries, or a limit the contract states", how=LIMIT,
       bound=_declared, covers=_declared_covered,
       says=lambda b, c: f"Values of {c} from {_num(b['lowest'])} to {_num(b['highest'])} are fine." if "lowest" in b else ""),
    _k("duplicates.row", "duplicates", "nothing: equal rows are counted", how=LIMIT),
    _k("hygiene.padding", "hygiene", "how the values were written in earlier deliveries", how=LIMIT),
    # ---- records
    _k("duplicates.key", "duplicates", "the columns that identify a record", bound=_most("extra_copies", "rows"),
       covers=_within("extra_copies", "rows"), says=lambda b, c: f"Up to {_pct(b['most'])} of a file's rows may repeat a key ({c})."),
    _k("stale.identical_to_previous", "stale_data", "the delivery before", bound=_content,
       covers=lambda d, b, rel: d.get("content") in b["content"],
       says=lambda b, c: "This same content may come again until it changes. After that, repeated content is a finding as before."),
    _k("ordering.out_of_window", "out_of_order", "the time of a record, and the period of its file", bound=_outside,
       covers=lambda d, b, rel: d.get("minutes_before", 1e18) <= b["before"] and d.get("minutes_after", 1e18) <= b["after"],
       says=lambda b, c: f"Records may lie up to {_num(b['before'])} minutes before and {_num(b['after'])} minutes after the period of their file."),
    _k("ordering.non_monotonic", "out_of_order", "the time of a record", bound=_most("descents", "of"), covers=_within("descents", "of"),
       says=lambda b, c: f"Up to {_pct(b['most'])} of a file's records may be out of order."),
    # ---- values
    _k("referential.orphan", "referential", "the source the column refers to", how=VALUES, bound=_values, says=_VALUE_WORDS),
    _k("referential.unknown_value", "closed_sets", "the values of earlier deliveries", how=VALUES, bound=_values, says=_VALUE_WORDS),
    _k("hygiene.format_drift", "hygiene", "the known values of the column", after=EXPECTED, itself=True, how=VALUES, bound=_values,
       says=_VALUE_WORDS),
    _k("hygiene.near_miss", "hygiene", "the known values of the column", after=EXPECTED, how=VALUES, bound=_values, says=_VALUE_WORDS),
    # ---- series
    _k("series.cadence_gap", "series", "how often readings come", bound=_gaps, covers=_gap_covered,
       says=lambda b, c: " ".join(x for x in (f"A series may be silent for up to {_num(b['minutes'])} minutes." if b["minutes"] else "",
                                              f"Nothing has to come from {_some(b['absent'], 20)}." if b["absent"] else "") if x)),
    _k("series.flatline", "series", "a measured value over time", bound=_runs, covers=_run_covered,
       says=lambda b, c: f"{c} may stay the same for up to {_num(b['most'])} readings."),
    # ---- along the deliveries
    _k("series.steps_missing", "steps", "records that come at an even step of time", bound=_most("missing", "of"), covers=_within("missing", "of"),
       says=lambda b, c: f"Up to {_pct(b['most'])} of the steps of a file may be without a record."),
    _k("mix.changed", "mix", "the shares of the values in earlier deliveries", bound=_mixes, covers=_mix_covered,
       says=lambda b, c: f"This mix of the values of {c} is fine: {_mix_words(b['shares'][-1])}."),
    # ---- what a table works out
    _k("result.far_out", "", "the other figures of the same column", bound=_most("most"), covers=_within("most"),
       says=lambda b, c: f"{c} may be up to {_num(b['most'])}."),
    _k("result.more_than_there", "", "the source the figures are added up from", bound=_most("times"), covers=_within("times"),
       says=lambda b, c: f"{c} may hold in all up to {_num(b['most'])} times what its source holds."),
    _k("result.assumed_rule", "", "a rule that was assumed when the table was built", bound=_most("rows"), covers=_within("rows"),
       says=lambda b, c: f"Up to {_num(b['most'])} rows may break the assumed rule “{c}”; it stays a rule that only tells."),
    # ---- the checks themselves
    _k("checks.not_run", "checks", "the columns the contract names for the checks", after=CONTRACT, bound=_reasons, covers=_reason_covered,
       says=lambda b, c: f"These checks of {c} need not run: {', '.join(b['checks'])}."),
    _k("checks.waits", "checks", "the files of the source a column refers to", bound=_reasons, covers=_reason_covered,
       says=lambda b, c: f"That these checks of {c} wait for another file is fine: {', '.join(b['checks'])}."),
    _k("checks.failed", "checks", "nothing", **_never(OWN_WORK + "the check runs again without an error")),
    # ---- the system's own work
    _k("files.unplaced", "", "the files beside a source", **_never("it is answered by naming where the files belong, or by setting them aside")),
    _k("person.report", "", "what a person reported", **_never("only a person closes what a person reported")),
    _k("pipeline.own_clock", "", "the steps that build a table", **_never(OWN_WORK + "the step uses the day of the workspace")),
    *(_k(f"run_health.{n}", "", w, **_never(OWN_WORK + over)) for n, w, over in (
        ("airflow_run_failed", "the loads", "a later load of the table succeeds"),
        ("change_unconfirmed", "the approved changes", "a load shows that the change holds, or it is taken back"),
        ("dag_paused", "the schedule", "the schedule is switched on again"),
        ("dag_never_run", "the schedule", "the pipeline has run once"),
        ("load_stale", "the times of the loads", "the table has been loaded again"),
        ("table_missing", "the tables", "the table is there again"),
        ("table_empty", "the tables", "the table holds rows again"),
        ("sums_differ", "the counts and sums of the table", "a load finds no difference"),
        ("chart_not_right", "the charts of the dashboards you accepted", "the chart is right again, was changed, or was taken away"),
        ("values_unfit", "the types the contract declares, read by the engine that builds the tables",
         "every value of the tables can be read as its type"),
        ("warehouse_unavailable", "the storage", "the storage can be read again"))),
    *(_k(f"warehouse.{n}", "", "the record of what the loads wrote", **_never(
        "it is decided on its page: the table is built again, or the change was made on purpose")) for n in (
        "changed_outside_load", "content_differs", "columns_changed", "table_missing", "copy_differs")),
))


def of(check_id: str) -> Kind | None:
    return KINDS.get(str(check_id or "").split(":", 1)[0])


def told_anew(check_id: str, found) -> str:
    """Why a finding of a kind no check raises any more is closed, when the same thing is told by the kind that took
    its place; '' for any other. The new finding is open beside it: nothing is lost."""
    k = of(check_id)
    now = k.retired if k is not None else ""
    if now and any(str(f).split(":", 1)[0] == now for f in found):
        return "the same change is told anew, with what is known about every column of it; the new finding is open in its place"
    return ""


def answerable(check_id: str) -> bool:
    k = of(check_id)
    return k is not None and not k.no_answer


def itself(check_id: str) -> bool:
    k = of(check_id)
    return k is not None and k.itself


def expected_after(check_id: str) -> bool:
    """An approved fix was made for just this: a later file that shows the same is what the change expects."""
    k = of(check_id)
    return k is not None and k.after == EXPECTED


def bound_of(finding) -> dict | None:
    """What an answer to this finding would cover (None: the evidence does not say, so it can only be closed).
    {}: the limit of the check takes the delivery in by itself."""
    k = of(finding.get("check_id") if isinstance(finding, dict) else finding.check_id)
    if k is None or k.no_answer:
        return None
    return k.bound(finding) if k.bound else {}


def says(check_id: str, bound: dict | None) -> str:
    """One answer as a sentence ("" when its limit says it: normal.py)."""
    k, col = of(check_id), str(check_id or "").partition(":")[2].split("->")[0]
    if k is None or not bound or k.says is None:
        return ""
    return k.says(bound, str(check_id).partition(":")[2] if k.name == "schema.renamed" else col)


def said(rec: dict) -> str:
    return says(rec.get("check_id") or "", rec.get("fine")) or "the accepted delivery is inside the limit"


# ------------------------------------------------------------------ what was answered, for the checks
def answers(cfg: dict, source_id: str, day: dt.date | None) -> list:
    """The answers about a source that hold on ``day`` (None: a source without periods)."""
    out = []
    for r in (cfg.get("fine") or {}).get(source_id) or ():
        d = r.get("day")
        if d is None or day is None or d <= day.isoformat():
            out.append(r)
    return out


def covered(finding, bounds: list) -> bool:
    """Everything a finding shows lies inside answers (or explanations) of the same check."""
    k = of(finding.get("check_id") if isinstance(finding, dict) else finding.check_id)
    if k is None or not bounds:
        return False
    if k.how == VALUES:
        got = _values(finding)
        return bool(got) and {str(v) for v in got["values"]} <= {str(v) for b in bounds for v in b.get("values") or ()}
    files = per_file(finding)
    return bool(k.covers and files) and all(any(k.covers(d, b, rel) for b in bounds) for rel, d in files.items())


COLUMN_VALUES = ("referential.orphan", "referential.unknown_value", "hygiene.format_drift", "hygiene.near_miss")


def values(ctx, spec, column: str, day: dt.date | None) -> set:
    """The values of a column somebody said are fine. One answer for every check of the column's values: a value that
    is fine is no typing mistake of another and needs no record behind it."""
    out: set = set()
    for r in answers(ctx.config, spec.source_id, day):
        kind, _, col = r["check_id"].partition(":")
        if kind in COLUMN_VALUES and col.split("->")[0] == column:
            out |= set((r.get("fine") or {}).get("values") or ())
    return out


def heed(ctx, spec, day: dt.date | None, findings: list) -> list:
    """The findings without what an answer covers. A finding of several files keeps the ones no answer covers."""
    said_ = [r for r in answers(ctx.config, spec.source_id, day) if (k := of(r["check_id"])) and k.covers]
    if not said_:
        return findings
    out = []
    for f in findings:
        k, bounds = of(f.check_id), [r["fine"] for r in said_ if r["check_id"] == f.check_id and r.get("fine")]
        if not bounds or k is None or k.covers is None:
            out.append(f)
            continue
        files = per_file(f)
        if not files:
            if not any(k.covers(f.observed, b, "") for b in bounds):
                out.append(f)
            continue
        left = {rel: d for rel, d in files.items() if not any(k.covers(d, b, rel) for b in bounds)}
        for rel in set(files) - set(left):
            ctx.stats.evaluate(f"answered:{f.check_id}")
        if left:
            f.observed = {**f.observed, "per_file": left, "files_affected": len(left)}
            f.files = [x for x in f.files if x in left] or list(left)
            out.append(f)
    return out
