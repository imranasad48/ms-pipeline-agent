"""A fix may repair what the system believes about a source (brief AC, stage 5): when its files come, how they are
named, which delivered column is which, in which unit a column comes. The agent proposes it with its reasons; the
rules here only look whether it holds:

  placed:<source>          every file the finding names has a place under the proposed contract, no file that had one
                           loses it, and the schedule it states leaves no more days without a file than before
  mapped:<source>.<column> a delivered name that is newly read as a declared column holds what that column held: the
                           same values, or values written alike, or numbers of the same size. Where it does not (a
                           category spelled anew, a unit that changed), the agent has to state the reason, which is
                           shown to the person who approves

Nothing here says which column became which, or why. A pair that does not hold is an objection, never a repair."""
from __future__ import annotations

import datetime as dt
import json
import re
import statistics

from .. import ledger as LEDGER
from ..contracts import periods as P

PLACED, MAPPED, CHECK = "placed:", "mapped:", LEDGER.CHECK
CONTRACT = "contract:it_can_be_read"


def about(case) -> list:
    """The findings of the case that are about files without a place, or the owner's word on how a source is delivered
    that gives such files their place."""
    from . import owner_says as OW
    return [t for t in case.targets or [case.incident] if t["check_id"] == LEDGER.CHECK
            or (OW.of(t) and json.loads(t.get("affected_files_json") or "[]"))]


def files_of(case) -> list:
    return [f.split("#", 1)[0] for f in case.affected_files] if about(case) else []


def later_days(settings, case, specs) -> list:
    """The days after the source's newest delivery that has a place on which another source of the case delivered:
    what the files without a place will be joined to."""
    from ..detection.schedule import due_dates
    if not about(case) or settings.data_root is None:
        return []
    return sorted({d for s in specs for d in due_dates(s, settings.data_root) if d > case.day})


def contract_errors(settings, case) -> str:
    """Why a contract as the proposal leaves it cannot be read ("" = every one of them can)."""
    from ..detection.manifest import ContractError
    try:
        specs_under(settings, case, case.staging)
    except (ContractError, ValueError, OSError) as ex:
        return " ".join(str(ex).replace(str(case.staging) + "/", "").split())[:500]
    return ""


def specs_under(settings, case, root) -> dict:
    """{source id: SourceSpec} of the workspace, with the contracts of the case's tables as they are under ``root``."""
    from ..detection.manifest import load_manifest, load_manifests
    from .case import contract_rel
    out: dict = {}
    for pid in [case.pipeline_id, *case.others]:
        path = root / contract_rel(pid, case.runtime)
        if path.is_file():
            for s in load_manifest(path, settings.detection_config()).sources:
                out.setdefault(s.source_id, s)
    for m in load_manifests(settings.contracts_dir or settings.live_path(case.contract_rel).parent, settings.detection_config()):
        for s in m.sources if case.runtime else ():
            out.setdefault(s.source_id, s)
    return out


def _places(settings, specs: dict) -> list:
    return LEDGER.places(specs, settings.data_root, settings.restricted_files, getattr(settings, "workspace_root", None))


# ------------------------------------------------------------------ every file has a place
def without_a_file(spec, have: set) -> list:
    """The days between the first and the last file of a source on which its schedule expects one and none is there."""
    from ..detection.schedule import _DAY, expected_files
    rxs: dict = {}
    days = sorted(d for rel in have if (d := _day(spec, rel, rxs)) is not None)
    out, day = [], days[0] if days else None
    while day is not None and day <= days[-1]:
        slots = expected_files(spec, day, "") if spec.at(day).cadence != "irregular" else []
        if slots and not any(s.rel.split("#", 1)[0] in have for s in slots):
            out.append(day)
        day += _DAY
    return out


def _day(spec, rel: str, rxs: dict | None = None):
    from ..detection.schedule import due_date
    per, why = P.place(spec, rel, rxs)
    return None if per is None or why else due_date(spec, per)


def placed_proof(settings, case) -> dict:
    """{source: {"ok", "why", "files", "left", "lost", "days_without"}} for the source of each finding."""
    from . import owner_says as OW
    out = {}
    old, new = specs_under(settings, case, case.originals), specs_under(settings, case, case.staging)
    was, now = {p.rel: p for p in _places(settings, old)}, {p.rel: p for p in _places(settings, new)}
    for t in [*about(case), *(t for t in case.targets or [case.incident] if OW.of(t) and t not in about(case))]:
        sid = str(t["source_id"])
        want = [f for f in (x.split("#", 1)[0] for x in json.loads(t["affected_files_json"])) if f in now]
        left = [f for f in want if now[f].kind != LEDGER.PLACED]
        twice = [f for f in want if len(now[f].sources) > 1 and len(was[f].sources) <= 1]
        lost = [r for r, p in was.items() if p.kind == LEDGER.PLACED and (now[r].kind != LEDGER.PLACED or set(p.sources) - set(now[r].sources))]
        bad, more = [], []
        if left:
            why = {f: LEDGER.reason(now[f], new.get(now[f].near)) for f in left[:3]}
            bad.append(f"{len(left)} of the {len(want)} file(s) still have no place: " + "; ".join(why.values()))
        if lost:
            bad.append(f"{len(lost)} file(s) that had a place would lose it: {', '.join(sorted(lost)[:3])}")
        if twice:
            bad.append(f"{len(twice)} file(s) would be read by two sources: {', '.join(twice[:3])}")
        for s in sorted({s for f in want for s in now[f].sources} | ({sid} if OW.of(t) else set())):
            if s in new and new[s].dated:
                before = {r for r, p in was.items() if s in p.sources}
                after = {r for r, p in now.items() if s in p.sources}
                gaps_was = without_a_file(old[s], before) if s in old else []
                gaps = [d for d in without_a_file(new[s], after) if d not in gaps_was]
                more += gaps
                if gaps:
                    bad.append(f"by the proposed schedule {len(gaps)} more day(s) lack their file ({', '.join(d.isoformat() for d in gaps[:3])})")
        if not want and OW.of(t) and not bad:
            out[sid] = {"ok": True, "files": 0, "left": [], "lost": [], "days_without": [], "why": "every file that had its place keeps it"}
            continue
        out[sid] = {"ok": bool(want) and not bad, "files": len(want), "left": left[:20], "lost": sorted(lost)[:20],
                    "days_without": [d.isoformat() for d in more[:20]],
                    "why": "; ".join(bad) if bad else "none of the files is there any more" if not want else
                    f"each of the {len(want)} file(s) has its place, and no other file loses its own"}
    return out


def without_them(settings, case, run) -> dict:
    """Is the table the same with and without the change when the files it is about are left away? What they add is
    then theirs alone, however a table groups its rows."""
    from . import triage as T
    from .checks import trial
    table, ignore = T.destination(case.staging / case.contract_rel)
    root = case.work / "control_root"
    if not root.is_dir():
        return {"ok": False, "why": "the case has no files but the ones it is about"}
    res = run(settings, case.staging, case.pipeline_id, case.steps, root, case.work, "patched_without")
    if (res["results"] or {}).get("step:load") != "pass":
        return {"ok": False, "why": "without the new files the changed pipeline does not load: "
                                    + "; ".join(f"{k}: {v}" for k, v in list((res.get("errors") or {}).items())[:2])[:300]}
    got = T.compare(trial(settings, case.work, "baseline"), trial(settings, case.work, "patched_without"), table, ignore)
    return {**got, "ok": bool(got.get("equal")), "why": f"its table {table} is the same but for what the new files bring"
            if got.get("equal") else f"its table {table} changes also where the new files are left away"}


# ------------------------------------------------------------------ a delivered name read as a declared column
def new_names(old: dict, new: dict) -> list:
    """[(source id, declared column, delivered name)] a proposal reads as a column and the contract did not."""
    out = []
    for sid, s in new.items():
        had = old[sid].aliases if sid in old else {}
        for col, names in s.aliases.items():
            out += [(sid, col, n) for n in names if n not in (had.get(col) or ()) and n != col]
    return out


def _written(v) -> str:
    """How a value is written: digits and letters by their kind, a run as one."""
    return re.sub(r"[^\W\d_]+", "a", re.sub(r"\d+", "9", str(v).strip()))


def _number(v):
    try:
        return float(str(v).strip().replace(",", ""))
    except ValueError:
        return None


def alike(per_file: list, new: list, dtype: str, cfg: dict) -> tuple:
    """(do the new values look like the column's earlier ones?, what was compared, the share of the same values).
    ``per_file``: the column's values in each earlier file, the oldest first."""
    from .. import roles as RO
    rule = cfg["mapping"]
    old = [v for xs in per_file for v in xs]
    if not old or not new:
        return False, "one of the two holds no value to compare", 0.0
    had = {str(v).strip() for v in old}
    same = sum(str(v).strip() in had for v in new) / len(new)
    if same >= rule["same_values"]:
        return True, f"{same:.0%} of its values are values the column held before", same
    if dtype in RO.NUMBERS:
        a, b = [x for v in old if (x := _number(v)) is not None], [x for v in new if (x := _number(v)) is not None]
        if not a or not b:
            return False, "its values are no numbers", same
        role, _ = RO.of_number([[x for v in xs if (x := _number(v)) is not None] for xs in per_file], cfg)
        if role not in RO.NO_RANGE:
            q = statistics.quantiles(a, n=20) if len(a) > 1 else [a[0], a[0]]
            mid = statistics.median(b)
            # values that move from file to file go on moving: as far again as they moved before is no other column
            mids = [statistics.median(xs) for ys in per_file if (xs := [x for v in ys if (x := _number(v)) is not None])]
            on = rule["steps_on"] * max((abs(y - x) for x, y in zip(mids, mids[1:])), default=0.0)
            low, high = min(q[0], min(mids) - on), max(q[-1], max(mids) + on)
            return low <= mid <= high, (f"the middle one of its values is {mid:g}; nine of ten of the column's lay between "
                                        f"{q[0]:g} and {q[-1]:g}" + (f", and the middle one moved by up to {on / rule['steps_on']:g} "
                                                                     "from file to file" if on else "")), same
    ways = {_written(v) for v in old}
    share = sum(_written(v) in ways for v in new) / len(new)
    if len(had) > rule["few_values"] and share >= rule["written_alike"]:
        return True, f"{share:.0%} of its values are written like the column's", same
    if len(had) <= rule["few_values"]:
        return False, (f"the column held {len(had)} different value(s) (such as {', '.join(sorted(had)[:4])}), and "
                       f"{1 - same:.0%} of the new ones are none of them (such as {', '.join(sorted({str(v) for v in new} - had)[:4])})"), same
    return False, f"only {share:.0%} of its values are written like the column's", same


def _records(settings, spec, rels: list, tokens) -> list:
    from ..detection.readers import profile_file
    from ..detection.schedule import _slot
    out = []
    for rel in rels:
        prof = profile_file(_slot(spec, settings.data_root, rel, None, None), spec, tokens)
        if prof.readable and prof.records:
            out.append(prof)
    return out


def mapping_proof(settings, case, reasons: dict | None = None) -> dict:
    """{"source.column": {"ok", "why", "name", "reason"}} for every delivered name the proposal newly reads as a
    declared column. ``reasons``: what the agent stated for the pairs whose content differs (decision.json)."""
    from .. import roles as RO
    old, new = specs_under(settings, case, case.originals), specs_under(settings, case, case.staging)
    pairs = new_names(old, new)
    if not pairs or settings.data_root is None:
        return {}
    cfg = settings.detection_config()
    tokens, keep = tuple(cfg["nulls"]["null_tokens"]), int(cfg["mapping"]["files"])
    reasons, out, read = reasons or {}, {}, {}
    mine = {f.split("#", 1)[0] for f in case.affected_files}

    def filled(prof, col):
        return [v for r in prof.records if (v := r.get(col)) is not None and str(v).strip() not in tokens]
    for sid, col, name in pairs:
        if sid not in read:
            every = [r for r, _ in P.files(new[sid], settings.data_root, settings.restricted_files)] if new[sid].dated else \
                [r for r in mine if P.place(new[sid], r)[1] == ""]
            with_it = [r for r in every if r in mine] or every[-keep:]
            before = [r for r in every if r not in mine][-keep:]
            read[sid] = (_records(settings, new[sid], with_it[-keep:], tokens), _records(settings, new[sid], before, tokens))
        now, earlier = read[sid]
        now = [p for p in now if name in p.delivered]
        earlier = [p for p in earlier if name not in p.delivered]
        reason = str(reasons.get(f"{sid}.{col}") or reasons.get(col) or "").strip()
        key = f"{sid}.{col}"
        if not now:
            out[key] = {"ok": False, "name": name, "why": f"no file of this finding has a column “{name}”"}
            continue
        values, dtype = [v for p in now for v in filled(p, col)], new[sid].expected_schema.get(col, "string")
        bad = sum(p.bad_values.get(col, {}).get("bad", 0) for p in now)
        fits = not values or bad / len(values) <= cfg["schema"]["type_bad_rate_tolerance"]
        ok, said, same = alike([filled(p, col) for p in earlier], values, dtype, cfg)
        if not fits:
            ok, said = False, f"{bad} of its {len(values)} values are no {dtype}"
        others = [(share, n) for n in {c for p in now for c in p.columns} - {col} if n not in {c for p in earlier for c in p.columns}
                  and (share := alike([filled(p, col) for p in earlier], [v for p in now for v in filled(p, n)], "string", cfg)[2])
                  >= same + cfg["mapping"]["better_by"]]
        if others:
            share, n = max(others)
            ok, said = False, f"“{n}” has {share:.0%} of its values in common with the column, and “{name}” {same:.0%}"
        # a column of a few words that is written with other words from now on: approving the change is approving them
        words = {str(v).strip() for v in values} - {str(v).strip() for p in earlier for v in filled(p, col)}
        few = not ok and bool(reason) and 0 < len(words) <= cfg["mapping"]["few_values"] and dtype not in RO.NUMBERS
        out[key] = {"ok": ok or (fits and bool(reason)), "name": name, "alike": ok, **({"reason": reason} if reason and not ok else {}),
                    **({"source": sid, "column": col, "words": sorted(words)} if few else {}),
                    "why": f"“{name}” is read as “{col}”: {said}" + (f". The stated reason: {reason}" if reason and not ok else "")}
    return out


def reasons(case) -> dict:
    from . import agent as A
    got = (A.read_decision(case) or {}).get("mapping")
    return {str(k): str(v) for k, v in got.items()} if isinstance(got, dict) else {}


# ------------------------------------------------------------------ what the agent reads
def write_facts(settings, case) -> None:
    """case/source_files.json: how the source is declared, every file of its folder with its place or the reason it
    has none, and for the newest files without a place which declared columns they lack and which they bring."""
    if not about(case):
        return
    cfg = settings.detection_config()
    specs = specs_under(settings, case, case.originals)
    every = _places(settings, specs)
    out = {}
    for t in about(case):
        sid = str(t["source_id"])
        spec = specs.get(sid)
        if spec is None:
            continue
        mine = [p for p in every if sid in p.sources or (p.kind == LEDGER.UNPLACED and p.near == sid)]
        loose = [p for p in mine if p.kind == LEDGER.UNPLACED]
        looks = []
        for p in loose[-int(cfg["mapping"]["files"]):]:
            try:
                prof = _records(settings, spec, [p.rel], tuple(cfg["nulls"]["null_tokens"]))
            except Exception as ex:                            # noqa: BLE001  (a fact about the file, not a failure)
                looks.append({"file": p.rel, "read": f"{type(ex).__name__}: {ex}"[:300]})
                continue
            looks.append({"file": p.rel, "read": "no record could be read as this source is declared"} if not prof else
                         {"file": p.rel, "rows": prof[0].row_count,
                          "columns_gone": [c for c in spec.expected_schema if c not in prof[0].columns],
                          "columns_new": [c for c in prof[0].columns if c not in spec.expected_schema]})
        named = int(cfg["files"]["named_to_agent"])
        placed = [p.rel for p in mine if p.kind == LEDGER.PLACED]
        out[sid] = {"declared": {"path_pattern": P.relative(spec.path_pattern), "cadence": spec.cadence,
                                 **({"weekday": spec.weekday, "weekday_means": LEDGER.DAYS[spec.weekday]} if spec.weekday is not None else {}),
                                 **({"parts": {k: list(v) for k, v in spec.parts.items()}} if spec.parts else {}),
                                 **({"earlier": list(spec.earlier)} if spec.earlier else {})},
                    "files_with_a_place": len(placed), "the_newest_of_them": placed[-named:],
                    "files_without_a_place": [{"file": p.rel, "why": LEDGER.reason(p, spec),
                                               "arrived": dt.datetime.fromtimestamp(p.mtime_ns / 1e9).isoformat(timespec="minutes")}
                                              for p in loose[-named:]],
                    "what_the_newest_hold": looks}
    (case.staging / "case" / "source_files.json").write_text(json.dumps(out, indent=1, default=str, ensure_ascii=False))
