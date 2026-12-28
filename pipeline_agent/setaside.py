"""Rows that are set aside report themselves (runtime/quarantine.py sets them aside).

  * every run that sets rows aside is an entry of the "handled automatically" feed (feed.py);
  * a person is told at once the first time a rule sets rows aside, and whenever the rows one load
    sets aside by one rule pass the workspace's threshold (treatment policy: quarantine_notify_rows)
    after being below it (`watch`, called by the service before it delivers alerts);
  * a person can say, per rule, that the rows are bad (`confirm`: recorded, nothing changes) or
    that they are real (`release`: healing/release.py takes the rule out of the contract, validated).

Read-only against the warehouse. What a person decided is kept in the state store (meta
``setaside:<pipeline>:<rule>``), with who and when.
"""
from __future__ import annotations

from .dashboard.ui.words import count as _count

import json
from pathlib import Path

from . import state as S
from . import treatment as T

SINCE = "setaside:since"                       # runs that finished before this are history: not notified
DECIDED = "setaside:decided:"                  # + <pipeline>:<rule> -> {decision, by, via, at, note, rows}

RULE_MEANS = {
    "out_of_range": "rows whose value of {col} is outside the allowed range",
    "null": "rows where {col} is empty",
    "orphan": "rows that refer to a record that does not exist ({col})",
    "frozen_run": "rows of a series that repeats exactly the same value again and again",
    "unparseable": "records that cannot be read",
    "named": "the rows of one file a person chose to leave out",
    "repeated": "rows that repeat an earlier row in every column (the first is kept)",
    "padded": "rows whose value of {col} has stray spaces or invisible characters around it",
}


def _read(warehouse, fn, default):
    from .runtime import storage as ST
    if not ST.exists(warehouse):
        return default
    try:
        return ST.read(warehouse, fn, timeout_s=10)
    except Exception:                                                 # noqa: BLE001  (busy or absent: nothing now)
        return default


def history(warehouse) -> list:
    """Every (run, rule) of a succeeded run, oldest first: [{pipeline_id, run_id, rule_id, rule,
    source_id, rows, at, max_fraction, worst_fraction}] (runs where the rule set nothing aside too)."""
    def q(con):
        have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {"_pa_run_quarantine", "_pa_runs"} <= have:
            return []
        cur = con.execute(
            "SELECT q.pipeline_id, q.run_id, q.rule_id, q.rule, q.source_id, q.rows, "
            "COALESCE(r.finished_at, r.started_at) AS at, q.max_fraction, q.worst_fraction "
            "FROM _pa_run_quarantine q JOIN _pa_runs r ON r.pipeline_id=q.pipeline_id AND r.run_id=q.run_id "
            "WHERE r.status='succeeded' ORDER BY at, r.rowid")      # runs in one second: in the order they ran
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]
    return _read(warehouse, q, [])


def now(warehouse, pipeline_id: str = "") -> list:
    """The rows set aside right now, per rule: [{pipeline_id, rule_id, rule, source_id, rows, at}]."""
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_quarantine'").fetchone():
            return []
        cur = con.execute("SELECT pipeline_id, rule_id, rule, source_id, COUNT(*) AS rows, MAX(quarantined_at) AS at "
                          "FROM _pa_quarantine " + ("WHERE pipeline_id=? " if pipeline_id else "")
                          + "GROUP BY pipeline_id, rule_id ORDER BY pipeline_id, rule_id",
                          (pipeline_id,) if pipeline_id else ())
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]
    return _read(warehouse, q, [])


def rows(warehouse, pipeline_id: str, rule_id: str, limit: int = 20) -> list:
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_quarantine'").fetchone():
            return []
        cur = con.execute("SELECT reason, source_file, period, row, original FROM _pa_quarantine "
                          "WHERE pipeline_id=? AND rule_id=? ORDER BY source_file, row LIMIT ?", (pipeline_id, rule_id, limit))
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]
    return _read(warehouse, q, [])


def contract_rules(contracts_dir, pipeline_id: str) -> dict:
    """{rule id: the rule as the contract declares it}."""
    import yaml
    try:
        raw = yaml.safe_load((Path(contracts_dir) / f"{pipeline_id}.yaml").read_text()) or {}
    except (OSError, yaml.YAMLError):
        return {}
    return {r["id"]: r for r in raw.get("quarantine") or [] if isinstance(r, dict) and r.get("id")}


def means(rule: dict) -> str:
    """What a rule keeps out of the table, for a person."""
    col = rule.get("column") or ", ".join(rule.get("columns") or []) or "a column"
    text = RULE_MEANS.get(str(rule.get("rule") or ""), "rows a rule of the contract selects").replace("{col}", str(col))
    words = {"min": "below", "min_exclusive": "at or below", "max": "above", "max_exclusive": "at or above"}
    if rule.get("rule") == "named" and rule.get("rows"):
        n = len(rule.get("rows") or [])
        return (f"the {_count(n, 'row')} of {Path(str(rule.get('file'))).name} a person chose to leave out "
                f"(row {', '.join(str(x) for x in (rule.get('rows') or [])[:10])}{' and more' if n > 10 else ''})")
    bounds = [f"{w} {rule[k]:,}" for k, w in words.items() if isinstance(rule.get(k), (int, float))]
    return text + (f" ({' or '.join(bounds)})" if bounds else "")


def decided(store, pipeline_id: str, rule_id: str) -> dict | None:
    raw = store.meta(f"{DECIDED}{pipeline_id}:{rule_id}")
    try:
        return json.loads(raw) if raw else None
    except ValueError:
        return None


def notices(hist: list, since: str, threshold: int) -> list:
    """The (run, rule) entries a person is told about at once: the first time a rule sets rows
    aside, and each time its rows in one load reach the threshold after being below it. Only for
    runs that finished after `since`."""
    out, last, seen = [], {}, set()
    for h in hist:
        key = (h["pipeline_id"], h["rule_id"])
        n, before = int(h["rows"] or 0), last.get(key, 0)
        why = ""
        if n > 0 and key not in seen:
            why = "first"
        elif n >= threshold > before:
            why = "threshold"
        if n > 0:
            seen.add(key)
        last[key] = n
        if why and str(h["at"] or "") >= since:
            out.append({**h, "why": why})
    return out


def watch(life, warehouse, contracts_dir, workspace_root) -> int:
    """Decide the notices for what was set aside since the last look. Returns how many are new."""
    store = life.store
    since = store.meta(SINCE)
    if not since:
        store.set_meta(SINCE, S.now_iso())
        return 0
    try:
        threshold = T.load(workspace_root).quarantine_notify_rows
    except T.PolicyError:
        threshold = T.DEFAULT_NOTIFY_ROWS
    n = 0
    for h in notices(history(warehouse), since, threshold):
        pid, rid = h["pipeline_id"], h["rule_id"]
        rule = contract_rules(contracts_dir, pid).get(rid) or {"rule": h.get("rule")}
        first = h["why"] == "first"
        n += bool(life.notify(
            f"q:{pid}:{rid}:{h['run_id']}", 1, None,
            "a rule set rows aside for the first time" if first else
            f"one load set aside {_count(int(h['rows']), 'row')} by one rule, which reaches your limit of {threshold:,}",
            f"A load of {pid} kept {_count(int(h['rows']), 'row')} out of the table: {means(rule)}. They are kept, with the "
            "reason, and nothing else was changed.",
            title="Rows were set aside", where=f"{pid}, {h.get('source_id') or ''}".rstrip(", "),
            seen=f"{_count(int(h['rows']), 'row')} of {h.get('source_id') or 'a source'} matched the rule “{rid}”.",
            effect=f"The table of {pid} was loaded without these rows.",
            can="Look at the rows, then say whether they are bad (they stay out) or real (they are loaded).",
            pipeline_id=pid, link=f"/quarantine/{pid}"))
    return n


def confirm(life, warehouse, pipeline_id: str, rule_id: str, note: str, by: dict) -> dict:
    """A person says the rows a rule sets aside are bad: they stay set aside. Recorded; an incident
    that waits for this confirmation is closed with it."""
    cur = next((r for r in now(warehouse, pipeline_id) if r["rule_id"] == rule_id), None)
    if cur is None and not any(h["pipeline_id"] == pipeline_id and h["rule_id"] == rule_id for h in history(warehouse)):
        raise SystemExit(f"no rule {rule_id!r} of {pipeline_id} has set rows aside")
    doc = {"decision": "bad", "by": by.get("decided_by", "unknown"), "via": by.get("decided_via", "unknown"),
           "at": by.get("decided_at") or S.now_iso(), "note": " ".join((note or "").split()), "rows": (cur or {}).get("rows", 0)}
    life.store.set_meta(f"{DECIDED}{pipeline_id}:{rule_id}", json.dumps(doc))
    closed = []
    for inc in pending_incidents(life, pipeline_id, rule_id):
        life.confirm_contained(inc["incident_id"], note, by)
        closed.append(inc["incident_id"])
    return {**doc, "pipeline_id": pipeline_id, "rule_id": rule_id, "incidents": closed}


def pending_incidents(life, pipeline_id: str, rule_id: str) -> list:
    """The incidents contained pending confirmation whose proposal added this rule."""
    from .healing.release import added_rules
    out = []
    if life.settings is None:
        return out
    for inc in life.store.incidents("pipeline_id=? AND status=?", (pipeline_id, S.CONTAINED)):
        root = life.settings.proposals_dir / str(inc.get("proposal_id") or "-")
        if root.is_dir() and rule_id in added_rules(root, f"contracts/{pipeline_id}.yaml"):
            out.append(inc)
    return out
