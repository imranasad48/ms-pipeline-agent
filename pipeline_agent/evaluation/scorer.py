"""THE GRADER.  This module is the ONLY code in the repo allowed to open error_manifest.json
(the planted ground truth). Detection and healing must never read it; the scenario builder
stores it outside the data root (scenario/ground_truth/) precisely so only this file does.

Per injection (DATA ERROR kinds) status is one of
    caught     an incident matching the mapping hit the injection's source+date(+file)
    missed     the type is observable by some check family, but no incident matched
    uncovered  invisible by design: type marked `blind` in mapping.yaml, OR the artifact is
               not monitored by any manifest. Never silently dropped.
Metrics:
    detection_recall           caught / all data-error injections           (headline, honest)
    detection_recall_in_scope  caught / (caught + missed)                   (excludes uncovered)
    detection_precision        matched incidents / total incidents          (see below)
Incidents are de-duplicated across pipelines on (source_id, check_id, business_date); an
incident is "matched" if it lines up with >=1 injection under checks+collateral patterns.
Environmental incidents (run_health.*: about the live warehouse, not the scenario) are
excluded from precision and reported separately.
DOMAIN EVENT injections are scored inversely: flagged (bad) vs ignored (good).
"""
from __future__ import annotations

import datetime as dt
import fnmatch
import json
import sqlite3
from pathlib import Path

import yaml

from . import settings as S
from .builder import scenario_dir


def load_mapping(path: Path | None = None) -> dict:
    return yaml.safe_load(Path(path or S.require("MAPPING_PATH")).read_text())


def own_key(home: Path, workspace: str, at: str) -> Path:
    """Where the answer key of a workspace's own injected fault is kept, under the name every reader but the
    scorer is refused (contracts' restricted files)."""
    return Path(home) / "answer_keys" / workspace / f"error_manifest_{at.replace(':', '')}.json"


def load_incidents(db: Path) -> list[dict]:
    """Incidents de-duplicated across pipelines; affected files unioned."""
    if not Path(db).exists():
        return []
    con = sqlite3.connect(db)
    con.row_factory = sqlite3.Row
    merged: dict = {}
    for r in con.execute("SELECT * FROM incidents ORDER BY business_date, pipeline_id, source_id, check_id"):
        key = (r["source_id"], r["check_id"], r["business_date"])
        d = merged.setdefault(key, {"source_id": r["source_id"], "check_id": r["check_id"],
                                    "business_date": r["business_date"], "severity": r["severity"],
                                    "check_family": r["check_family"], "pipelines": [], "files": set(),
                                    "incident_ids": []})
        d["pipelines"].append(r["pipeline_id"])
        d["incident_ids"].append(r["incident_id"])
        d["files"].update(f.split("#", 1)[0] for f in json.loads(r["affected_files_json"]))
    con.close()
    return [{**d, "files": sorted(d["files"])} for d in merged.values()]


def _norm(target: str) -> str:
    return target.split("#", 1)[0]


def _date_ok(inc_date: str, inj_date: str, window: int) -> bool:
    return abs((dt.date.fromisoformat(inc_date) - dt.date.fromisoformat(inj_date)).days) <= window


def _location_matches(inc: dict, inj: dict, window: int) -> bool:
    """Same source (via mapping), date within window, and file named by the incident (if it names any)."""
    return _date_ok(inc["business_date"], inj["business_date"], window) and _file_matches(inc, inj)


def _file_matches(inc: dict, inj: dict) -> bool:
    target = _norm(inj["target"])
    if "/" not in target:            # a table target (no file path): match on source + date only
        return True
    if not inc["files"]:
        return True
    return any(fnmatch.fnmatch(f, target) for f in inc["files"])


def _matches_any(check_id: str, patterns: list) -> bool:
    return any(fnmatch.fnmatch(check_id, p) for p in patterns)


def _owner(sources, rel: str):
    """The contract source whose path pattern names this data-root-relative file."""
    from pipeline_agent.contracts import periods as P
    for spec in sources or ():
        if spec.dated:
            if P.compile_pattern(spec.path_pattern).fullmatch(rel):
                return spec
        elif P.relative(spec.path_pattern) == rel:
            return spec
    return None


def _record_count(data_root: Path | None, target: str, sources=None):
    """Records in a JSON target file (None = unknown / not applicable). Read with the reader options
    of the contract source owning the file; without one, a JSON document's records are the document
    itself when it is a list, or its only list-valued member."""
    if data_root is None or "/" not in target:
        return None
    rel = _norm(target)
    p = Path(data_root) / rel
    spec = _owner(sources, rel)
    if spec is not None:
        if spec.format != "json":
            return None
        from pipeline_agent.detection.readers import profile_file
        from pipeline_agent.detection.schedule import _slot
        prof = profile_file(_slot(spec, Path(data_root), rel, None, None), spec, [])
        return prof.row_count if prof.readable else None
    try:
        d = json.loads(p.read_text())
    except (OSError, ValueError):
        return None
    if isinstance(d, list):
        return len(d)
    lists = [v for v in d.values() if isinstance(v, list)] if isinstance(d, dict) else []
    return len(lists[0]) if len(lists) == 1 else None


def score_scenario(failure_type: str, entries: list, incidents: list, mapping: dict,
                   data_root: Path | None = None, sources=None) -> dict:
    """Pure scoring of one scenario. `entries` = manifest entries, `incidents` = load_incidents().
    `data_root` (optional) lets the grader check whether an injection had anything to act on."""
    tmap = mapping["types"][failure_type]
    window = int(tmap.get("date_window_days", 0))
    blind = bool(tmap.get("blind"))
    primary, collateral = tmap.get("checks", []), tmap.get("collateral", [])
    freshness_only = set(mapping.get("freshness_only_artifacts", []))
    content_checks = bool(primary) and not all(p.startswith("freshness.") for p in primary)
    art_src = mapping["artifact_sources"]
    env_prefix = tuple(mapping.get("environmental_check_prefixes", []))

    env = [i for i in incidents if i["check_id"].startswith(env_prefix)]
    scored_inc = [i for i in incidents if not i["check_id"].startswith(env_prefix)]

    def src_incidents(inj):
        sid = art_src.get(inj["artifact_id"])
        return [i for i in scored_inc if sid is not None and i["source_id"] == sid]

    data_inj = [e for e in entries if e["is_data_error"]]
    dom_inj = [e for e in entries if not e["is_data_error"]]
    matched_ids: set = set()
    rows, status_by_error = [], {}

    for inj in data_inj:
        sid = art_src.get(inj["artifact_id"])
        cands = [i for i in src_incidents(inj) if _location_matches(i, inj, window)]
        if sid is None:
            status, why = "uncovered", "unmonitored artifact"
        elif blind:
            status, why = "uncovered", "no check family can see this failure type"
        elif inj["artifact_id"] in freshness_only and content_checks:
            status, why = "uncovered", "detector does not parse this format (freshness checks only)"
        elif tmap.get("needs_records") and _record_count(data_root, inj["target"], sources) == 0:
            status, why = "uncovered", "target file has zero records: no observable effect"
        else:
            hit = [i for i in cands if _matches_any(i["check_id"], primary)]
            status, why = ("caught", "") if hit else ("missed", "no matching incident")
        incidental = bool(cands) if status == "uncovered" and sid is not None else False
        status_by_error[inj["error_id"]] = status
        rows.append({"error_id": inj["error_id"], "status": status, "why": why,
                     "incidental_flag": incidental, "flagged": bool(cands), "artifact_id": inj["artifact_id"],
                     "target": inj["target"], "business_date": inj["business_date"]})
        for i in cands:
            if _matches_any(i["check_id"], primary + collateral):
                matched_ids.add((i["source_id"], i["check_id"], i["business_date"]))

    n = len(data_inj)
    caught = sum(r["status"] == "caught" for r in rows)
    missed = sum(r["status"] == "missed" for r in rows)
    uncovered = sum(r["status"] == "uncovered" for r in rows)
    matched_inc = sum((i["source_id"], i["check_id"], i["business_date"]) in matched_ids for i in scored_inc)

    domain = None
    if dom_inj:
        flagged_rows = []
        for inj in dom_inj:
            sid = art_src.get(inj["artifact_id"])
            hit = [i for i in src_incidents(inj)
                   if i["severity"] != "info" and _location_matches(i, inj, window)]
            flagged_rows.append({"error_id": inj["error_id"], "flagged": bool(hit),
                                 "monitored": sid is not None, "target": inj["target"],
                                 "business_date": inj["business_date"],
                                 "checks": sorted({i["check_id"] for i in hit})})
        domain = {"injections": len(dom_inj), "flagged": sum(r["flagged"] for r in flagged_rows),
                  "correctly_ignored": sum(not r["flagged"] for r in flagged_rows),
                  "unmonitored": sum(not r["monitored"] for r in flagged_rows), "rows": flagged_rows}

    def ratio(a, b):
        return None if b == 0 else round(a / b, 4)

    return {
        "failure_type": failure_type, "kind": "domain_event" if tmap.get("kind") == "domain_event" else "data_error",
        "injections": n, "caught": caught, "missed": missed, "uncovered": uncovered,
        "uncovered_reasons": {w: sum(r["why"] == w for r in rows if r["status"] == "uncovered")
                              for w in sorted({r["why"] for r in rows if r["status"] == "uncovered"})},
        "incidental_flags_on_uncovered": sum(r["incidental_flag"] for r in rows),
        "detection_recall": ratio(caught, n),
        "detection_recall_in_scope": ratio(caught, caught + missed),
        "incidents_total": len(scored_inc), "incidents_matched": matched_inc,
        "detection_precision": ratio(matched_inc, len(scored_inc)) if n else None,
        "environmental_incidents": len(env), "domain": domain, "rows": rows,
        "unmatched_incident_checks": sorted({i["check_id"] for i in scored_inc
                                             if (i["source_id"], i["check_id"], i["business_date"]) not in matched_ids})[:15],
    }


def aggregate(results: list) -> dict:
    de = [r for r in results if r["kind"] == "data_error"]
    tot = lambda k: sum(r[k] for r in de)
    n, c, m = tot("injections"), tot("caught"), tot("missed")
    inc, mat = tot("incidents_total"), tot("incidents_matched")
    return {"injections": n, "caught": c, "missed": m, "uncovered": tot("uncovered"),
            "detection_recall": round(c / n, 4) if n else None,
            "detection_recall_in_scope": round(c / (c + m), 4) if c + m else None,
            "detection_precision": round(mat / inc, 4) if inc else None,
            "incidents_total": inc, "incidents_matched": mat}


def mapped_sources(mapping: dict) -> set:
    """Detection source ids the evaluation injects into (mapping.yaml artifact_sources)."""
    return {v for v in (mapping.get("artifact_sources") or {}).values() if v}


def _workspace_sources() -> list:
    """The workspace contracts' sources (how each data file is read), or [] without a workspace."""
    from pipeline_agent.detection.manifest import load_manifests, sources_by_id
    ws = getattr(S, "WORKSPACE", None)
    if not ws:
        return []
    from pipeline_agent import workspace as W
    return list(sources_by_id(load_manifests(W.load(ws).contracts)).values())


def score_types(types: list, seed: int, root: Path | None = None, mapping: dict | None = None,
                out_dir: Path | None = None, mapped_sources_only: bool = False,
                incidents_dir: Path | None = None) -> list:
    """mapped_sources_only: score only incidents on sources named in artifact_sources. A workspace
    may watch more sources than the generator injects into (14 contracts vs the 5 original); their
    incidents are neither true nor false positives for this experiment."""
    mapping = mapping or load_mapping()
    keep = mapped_sources(mapping) if mapped_sources_only else None
    out = (out_dir or S.require("RESULTS_DIR")) / "detection"
    out.mkdir(parents=True, exist_ok=True)
    sources = _workspace_sources()
    results = []
    for t in types:
        sdir = scenario_dir(t, seed, root)
        gt = sdir / "ground_truth" / "error_manifest.json"
        if not gt.exists():
            raise SystemExit(f"scenario {t}/{seed} not built")
        db = (Path(incidents_dir) / f"{t}.db") if incidents_dir else sdir / "incidents.db"
        if not db.exists():
            raise SystemExit(f"scenario {t}/{seed}: run `run-detection` first")
        entries = json.loads(gt.read_text())["entries"]      # <-- the one and only read of the answer key
        incidents = load_incidents(db)
        if keep is not None:
            incidents = [i for i in incidents if i["source_id"] in keep]
        res = score_scenario(t, entries, incidents, mapping, sdir / "data", sources)
        res["seed"] = seed
        res["precision_scope"] = "mapped sources" if keep is not None else "all sources"
        (out / f"{t}.json").write_text(json.dumps(res, indent=1))
        results.append(res)
    return results


def score_business(failure_type: str, seed: int, new_alerts: list, feeds: dict, mapping: dict,
                   root: Path | None = None, not_raised: list | None = None) -> dict:
    """How many injected real-world events raise a business alert. ``new_alerts``: the alerts the
    scenario raises that clean data does not ({rule_id, tables, entity, day}); ``feeds``: {table:
    [source ids its pipeline reads]}. An alert is about an injection when it is on a table fed by
    the injection's source and either names one of the injection's affected records (a value of the
    alert's entity is one of the keys, or a part of one) or, when it names none, is dated on the
    injection's business date (within the type's date window). Counts only: the answer key is read
    here and nowhere else."""
    import re
    gt = scenario_dir(failure_type, seed, root) / "ground_truth" / "error_manifest.json"
    entries = json.loads(gt.read_text())["entries"]
    tmap = mapping["types"][failure_type]
    window = int(tmap.get("date_window_days", 0))
    art_src = mapping["artifact_sources"]
    by_key = by_day = 0
    no_alert_on_source = no_match = 0
    used = set()
    for en in entries:
        src = art_src.get(en["artifact_id"])
        cands = [(i, a) for i, a in enumerate(new_alerts) if any(src in (feeds.get(t) or []) for t in a["tables"])]
        keys = set()
        for k in en.get("affected_keys") or []:
            keys.add(str(k))
            keys.update(p for p in re.split(r"[|:#,; ]+", str(k)) if p)
        hit = [i for i, a in cands if any(str(v) in keys for v in a["entity"].values())]
        if hit:
            by_key += 1
            used.update(hit)
            continue
        hit = [i for i, a in cands if a["day"] and _date_ok(a["day"], en["business_date"], window)
               and not any(str(v) in keys for v in a["entity"].values())]
        if hit and (not keys or en.get("affected_keys_truncated") or not _comparable(cands, keys)):
            by_day += 1
            used.update(hit)
            continue
        if not cands:
            no_alert_on_source += 1
        else:
            no_match += 1
        if not_raised is not None:
            not_raised.append((src, keys))
    return {"failure_type": failure_type, "injections": len(entries), "raised": by_key + by_day,
            "matched_by_record": by_key, "matched_by_day": by_day,
            "not_raised_no_alert_on_its_source": no_alert_on_source, "not_raised_alerts_are_about_other_records": no_match,
            "new_alerts_about_no_injection": len(new_alerts) - len(used)}


def explain_not_raised(failure_type: str, seed: int, new_alerts: list, feeds: dict, mapping: dict, rules: list,
                       warehouse, clean_warehouse, as_of, root: Path | None = None) -> dict:
    """Why an injected real-world event raised no new business alert, from the loaded data: for each
    such event and each rule on a table its source feeds, what the rule's own columns hold for the
    event's records in the scenario's warehouse and in the clean one. Reasons and counts only: no
    record is named (the answer key is read here and nowhere else).

    For a rule that compares two times (later_than), per event one of:
      not in the table           no loaded row carries one of the event's records
      time is empty              its rows have no value in the rule's time column (the thing has not happened in the data)
      reference is empty         its rows have no value in the reference column
      not later than allowed     both times are there and the time is not later than the reference by more than the allowance
      matched before too         the rule matches it, and matched the same record on the same day in the clean data:
                                 the alert exists, it is not new
      matches                    the rule matches it and the alert is new (then the scorer's matching missed it)
    """
    import sqlite3
    from collections import Counter

    from .. import business as B
    missed: list = []
    score_business(failure_type, seed, new_alerts, feeds, mapping, root, not_raised=missed)
    reasons: Counter = Counter()
    detail = []

    def rows_of(db, rule, keys):
        per = rule.get("per") or []
        if not per or rule["kind"] != "later_than" or not isinstance(rule.get("reference"), dict) \
                or rule["reference"].get("table"):
            return None
        a, b = rule["time"], rule["reference"]["column"]
        from ..runtime import storage as ST
        try:
            marks = ", ".join("?" * len(keys))
            where = " OR ".join(f'CAST("{c}" AS TEXT) IN ({marks})' for c in per)
            sql = (f'SELECT {", ".join(chr(34) + c + chr(34) for c in per)}, "{a}", "{b}", '
                   f'(julianday("{a}") - julianday("{b}")) * 86400.0, date("{a}") FROM "{rule["table"]}" WHERE {where}')
            return ST.read(db, lambda con: [
                (tuple(r[:len(per)]), r[len(per)], r[len(per) + 1], r[len(per) + 2], r[len(per) + 3])
                for r in con.execute(sql, sorted(keys) * len(per))], tables=[rule["table"]])
        except (sqlite3.Error, ST.StorageUnavailable, FileNotFoundError):
            return None

    clean_ids = set()
    found = B.evaluate(clean_warehouse, rules, as_of)
    for rid, ms in found.items():
        if isinstance(ms, list):
            clean_ids |= {B.alert_id(rid, m["entity"], m["day"]) for m in ms}
    for src, keys in missed:
        mine = [r for r in rules if any(src in (feeds.get(t) or []) for t in ({r["table"]} | {
            r[k]["table"] for k in ("limit", "reference") if isinstance(r.get(k), dict) and r[k].get("table")}))]
        if not mine:
            reasons["no rule reads a table this source feeds"] += 1
            continue
        said = []
        for rule in mine:
            got = rows_of(warehouse, rule, keys) if keys else None
            if got is None:
                said.append((rule["id"], "this kind of rule is not explained here", {}))
                continue
            allow = B.parse_allowance(rule.get("allowance", 0))
            before = {r[0]: r for r in rows_of(clean_warehouse, rule, keys) or []}
            if not got:
                said.append((rule["id"], "not in the table", {}))
                continue
            for ent, t, ref, late, day in got:
                was = before.get(ent)
                d = {"seconds_late": None if late is None else round(late), "day_of_the_time": day,
                     "in_clean_data": None if was is None else {
                         "seconds_late": None if was[3] is None else round(was[3]), "day_of_the_time": was[4],
                         "time_is_empty": was[1] in (None, "")}}
                if t in (None, ""):
                    why = "time is empty"
                elif ref in (None, ""):
                    why = "reference is empty"
                elif late is None or late <= allow:
                    why = "not later than allowed"
                elif B.alert_id(rule["id"], dict(zip(rule["per"], ent)), day or "") in clean_ids:
                    why = "matched before too"
                else:
                    why = "matches"
                said.append((rule["id"], why, d))
        order = ["matches", "matched before too", "not later than allowed", "reference is empty", "time is empty",
                 "not in the table", "this kind of rule is not explained here"]
        best = min(said, key=lambda x: order.index(x[1]))
        reasons[f"{best[0]}: {best[1]}"] += 1
        detail.append({"rule": best[0], "why": best[1], "records_of_the_event_in_the_table": len(said), **best[2]})
    return {"failure_type": failure_type, "not_raised": len(missed), "reasons": dict(reasons), "detail": detail}


def _comparable(cands: list, keys: set) -> bool:
    """Could the alerts' entities name the injection's records at all (the same kind of identifier)?
    True when some alert entity value has the shape of some key (same length and character classes)."""
    import re
    def shape(s):
        return re.sub(r"[a-z]", "a", re.sub(r"[A-Z]", "A", re.sub(r"\d", "9", str(s))))
    shapes = {shape(k) for k in keys}
    return any(shape(v) in shapes for _, a in cands for v in a["entity"].values())


def first_injection_target(failure_type: str, seed: int, root: Path | None = None) -> dict:
    """(business_date, target file, artifact) of the first injection in a scenario.

    Exists so the healing arm can manufacture an incident for a domain event WITHOUT opening
    the answer key itself: reading error_manifest.json stays confined to this module.
    """
    gt = scenario_dir(failure_type, seed, root) / "ground_truth" / "error_manifest.json"
    entries = sorted(json.loads(gt.read_text())["entries"], key=lambda e: (e["business_date"], e["target"]))
    if not entries:
        raise SystemExit(f"scenario {failure_type}/{seed} has no injections")
    e = entries[0]
    return {"business_date": e["business_date"], "target": e["target"], "artifact_id": e["artifact_id"],
            "source": e["source"]}
