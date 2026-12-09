"""Business rules and business alerts: what the business wants to hear about in data that is correct.

A data-quality check asks "is this data what the source meant to send?". A business rule asks "does
this correctly loaded data describe something the business must act on?": a cold room that got too
warm, a delivery later than promised, stock past its expiry date. Those are real-world events, not
data errors: they are never triaged, healed, quarantined or altered, and only a person closes them.

Rules are declared in the workspace (``business/rules.yaml``; never in a generated contract), by a
person, on the dashboard or with ``pa business``. Every change is validated against the loaded data,
versioned and logged with who and when (``business/rules.log.jsonl``). Three kinds:

  limit        a value above (or below) a limit: a fixed number, another column of the same row, or
               a column of another table matched on key columns
  later_than   one time later than another by more than an allowance (the other time may be in
               another table)
  past_date    a date in the past, relative to the workspace clock or to a date of the same row,
               while a condition holds

Each has a name, a plain-language message and a treatment (``record``: shown and in the daily
digest; ``notify``: also emailed at once). Evaluation is deterministic SQL, read-only, on the
tables the pipelines loaded. Matching rows are grouped into one alert per entity (the rule's
``per`` columns) and day, kept in the state store (table ``business_alerts``).
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import sqlite3
from pathlib import Path

import yaml

FILE, LOG = "rules.yaml", "rules.log.jsonl"
KINDS = ("limit", "later_than", "past_date")
KIND_LABEL = {"limit": "a value beyond a limit", "later_than": "one time later than another",
              "past_date": "a date in the past while a condition holds"}
TREATMENTS = ("record", "notify")
TREATMENT_LABEL = {"record": "show it and put it in the daily digest", "notify": "email me at once"}
OPS = {"is": "=", "is_not": "<>", "above": ">", "below": "<", "at_least": ">=", "at_most": "<="}
UNARY = {"empty": "({c} IS NULL OR TRIM({c}) = '')", "present": "({c} IS NOT NULL AND TRIM({c}) <> '')"}
ID_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RULE_KEYS = {"id", "name", "kind", "table", "message", "treatment", "per", "date", "when",
             "column", "direction", "limit", "time", "reference", "allowance", "relative_to"}
MAX_ALERTS_PER_RULE = 5000

class RuleError(ValueError):
    """A rule a person can fix: the message says what is wrong."""


def folder(workspace_root) -> Path:
    return Path(workspace_root) / "business"


# ------------------------------------------------------------------ the rules file
def load(workspace_root) -> dict:
    """{version, rules: [rule, ...]} as written (an absent file: no rules)."""
    p = folder(workspace_root) / FILE
    if not p.exists():
        return {"version": 0, "rules": []}
    try:
        doc = yaml.safe_load(p.read_text()) or {}
    except (OSError, yaml.YAMLError) as ex:
        raise RuleError(f"{p} cannot be read: {ex}") from None
    if not isinstance(doc, dict) or not isinstance(doc.get("rules", []), list):
        raise RuleError(f"{p} must hold `rules:` as a list")
    return {"version": int(doc.get("version") or 0), "rules": [check_shape(r) for r in doc.get("rules") or []]}


def history(workspace_root) -> list:
    out = []
    try:
        for ln in (folder(workspace_root) / LOG).read_text().splitlines():
            if ln.strip():
                out.append(json.loads(ln))
    except (OSError, ValueError):
        pass
    return out[::-1]


def _save(workspace_root, doc: dict, decided: dict, what: str) -> dict:
    d = folder(workspace_root)
    d.mkdir(parents=True, exist_ok=True)
    new = {"version": int(doc.get("version") or 0) + 1, "rules": doc["rules"]}
    head = ("# Business rules of this workspace: what the business wants to hear about in correctly loaded data.\n"
            "# Set by a person (the Business page of the dashboard, or `pa business`); every change is logged in\n"
            "# rules.log.jsonl. Not part of any generated contract.\n")
    tmp = d / (FILE + ".tmp")
    tmp.write_text(head + yaml.safe_dump(new, sort_keys=False, allow_unicode=True, width=110))
    tmp.replace(d / FILE)
    with open(d / LOG, "a") as f:
        f.write(json.dumps({"version": new["version"], "at": decided.get("decided_at") or _now(),
                            "by": decided.get("decided_by", "unknown"), "via": decided.get("decided_via", "unknown"),
                            "change": what}, ensure_ascii=False) + "\n")
    return new


def _now() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


# ------------------------------------------------------------------ the shape of a rule
def _ident(value, what: str) -> str:
    if not isinstance(value, str) or not ID_RE.match(value):
        raise RuleError(f"{what} must be a plain name (letters, digits, underscore), not {value!r}")
    return value


def parse_allowance(value) -> float:
    """An allowance as seconds: a number of seconds, or a duration such as 30m, 6h, 2d, 1d12h."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if value < 0:
            raise RuleError("the allowance cannot be negative")
        return float(value)
    text = str(value or "").strip().lower()
    if re.fullmatch(r"\d+(\.\d+)?", text or "0"):         # a bare number: seconds
        return float(text or 0)
    parts = re.findall(r"(\d+(?:\.\d+)?)\s*([dhms])", text)
    if not parts or "".join(a + b for a, b in parts) != text.replace(" ", ""):
        raise RuleError(f"the allowance {value!r} is not a duration: write it like 30m, 6h, 2d or 1d12h (0 for none)")
    return sum(float(n) * {"d": 86400, "h": 3600, "m": 60, "s": 1}[u] for n, u in parts)


def check_shape(rule) -> dict:
    """The rule with defaults filled in; RuleError for anything a table cannot be asked."""
    if not isinstance(rule, dict):
        raise RuleError("a rule must be a mapping")
    extra = set(rule) - RULE_KEYS
    if extra:
        raise RuleError(f"unknown field(s) in a rule: {', '.join(sorted(extra))}")
    r = dict(rule)
    _ident(r.get("id"), "the rule's id")
    if not str(r.get("name") or "").strip():
        raise RuleError(f"rule {r['id']}: give it a name a person will recognise")
    if r.get("kind") not in KINDS:
        raise RuleError(f"rule {r['id']}: the kind must be one of {', '.join(KINDS)}")
    _ident(r.get("table"), f"rule {r['id']}: the table")
    if not str(r.get("message") or "").strip():
        raise RuleError(f"rule {r['id']}: write the message a person reads when this happens")
    r["treatment"] = r.get("treatment") or "record"
    if r["treatment"] not in TREATMENTS:
        raise RuleError(f"rule {r['id']}: the treatment must be one of {', '.join(TREATMENTS)} (a business alert is "
                        "never quarantined, blocked or healed; only a person closes it)")
    r["per"] = [_ident(c, f"rule {r['id']}: a `per` column") for c in (r.get("per") or [])]
    if r.get("date"):
        _ident(r["date"], f"rule {r['id']}: the date column")
    when = r.get("when") or []
    if not isinstance(when, list):
        raise RuleError(f"rule {r['id']}: `when` must be a list of conditions")
    r["when"] = [_condition(r["id"], c) for c in when]
    kind = r["kind"]
    if kind == "limit":
        _ident(r.get("column"), f"rule {r['id']}: the column")
        if r.get("direction") not in ("above", "below"):
            raise RuleError(f"rule {r['id']}: say whether the value must not be `above` or `below` the limit")
        r["limit"] = _other(r["id"], r.get("limit"), "limit", value_ok=True)
    elif kind == "later_than":
        _ident(r.get("time"), f"rule {r['id']}: the time column")
        r["reference"] = _other(r["id"], r.get("reference"), "reference", value_ok=False)
        r["allowance"] = r.get("allowance", 0)
        parse_allowance(r["allowance"])
    else:
        _ident(r.get("column"), f"rule {r['id']}: the date column that must not be in the past")
        r["relative_to"] = r.get("relative_to") or "clock"
        if r["relative_to"] != "clock":
            _ident(r["relative_to"], f"rule {r['id']}: `relative_to` (clock, or a date column of the same row)")
    return {k: v for k, v in r.items() if v not in (None, "", [])}


def _other(rid: str, spec, what: str, value_ok: bool) -> dict:
    """{value} | {column} | {table, column, match: {this column: that column}}."""
    if value_ok and isinstance(spec, (int, float)) and not isinstance(spec, bool):
        return {"value": spec}
    if isinstance(spec, str):
        return {"column": _ident(spec, f"rule {rid}: the {what} column")}
    if not isinstance(spec, dict) or set(spec) - {"value", "column", "table", "match"}:
        raise RuleError(f"rule {rid}: the {what} is " + ("a number, " if value_ok else "") +
                        "a column of the same table, or a column of another table with the columns that match")
    if "value" in spec:
        if not value_ok or isinstance(spec["value"], bool) or not isinstance(spec["value"], (int, float)) or len(spec) > 1:
            raise RuleError(f"rule {rid}: a fixed {what} is a number and nothing else")
        return {"value": spec["value"]}
    out = {"column": _ident(spec.get("column"), f"rule {rid}: the {what} column")}
    if "table" in spec or "match" in spec:
        out["table"] = _ident(spec.get("table"), f"rule {rid}: the {what}'s table")
        m = spec.get("match")
        if not isinstance(m, dict) or not m:
            raise RuleError(f"rule {rid}: say which columns match between {out['table']} and the rule's table "
                            "(match: {this column: that column})")
        out["match"] = {_ident(a, f"rule {rid}: a matching column"): _ident(b, f"rule {rid}: a matching column")
                        for a, b in m.items()}
    return out


def _condition(rid: str, c) -> dict:
    if not isinstance(c, dict) or "column" not in c:
        raise RuleError(f"rule {rid}: a condition needs a column")
    col = _ident(c["column"], f"rule {rid}: a condition's column")
    ops = [k for k in c if k != "column"]
    if len(ops) != 1 or ops[0] not in (*OPS, "in", *UNARY):
        raise RuleError(f"rule {rid}: a condition on {col} is one of: {', '.join((*OPS, 'in', *UNARY))}")
    op, v = ops[0], c[ops[0]]
    if op in UNARY:
        return {"column": col, op: True}
    if op == "in":
        if not isinstance(v, list) or not v or any(isinstance(x, (dict, list)) for x in v):
            raise RuleError(f"rule {rid}: `in` needs a list of values")
        return {"column": col, "in": list(v)}
    if isinstance(v, (dict, list)) or v is None:
        raise RuleError(f"rule {rid}: the condition on {col} needs a value")
    return {"column": col, op: v}


def parse_condition(text: str) -> dict:
    """A condition typed by a person: ``col=value``, ``col!=value``, ``col>3``, ``col>=3``, ``col<3``,
    ``col<=3``, ``col in a|b|c``, ``col empty``, ``col present``."""
    t = text.strip()
    m = re.match(r"^(\w+)\s+(empty|present)$", t)
    if m:
        return {"column": m.group(1), m.group(2): True}
    m = re.match(r"^(\w+)\s+in\s+(.+)$", t)
    if m:
        return {"column": m.group(1), "in": [_value(x) for x in m.group(2).split("|")]}
    m = re.match(r"^(\w+)\s*(!=|>=|<=|=|>|<)\s*(.*)$", t)
    if not m:
        raise RuleError(f"the condition {text!r} is not understood: write it like status=open, qty>0, "
                        "type in a|b, note empty")
    op = {"=": "is", "!=": "is_not", ">": "above", "<": "below", ">=": "at_least", "<=": "at_most"}[m.group(2)]
    return {"column": m.group(1), op: _value(m.group(3))}


def _value(text: str):
    t = text.strip().strip("'\"")
    try:
        return int(t)
    except ValueError:
        try:
            return float(t)
        except ValueError:
            return t


def describe(rule: dict) -> str:
    """What a rule watches, for a person."""
    t, when = rule["table"], ""
    if rule.get("when"):
        def one(c):
            op = next(k for k in c if k != "column")
            words = {"is": "is", "is_not": "is not", "above": "is above", "below": "is below", "at_least": "is at least",
                     "at_most": "is at most", "in": "is one of", "empty": "is empty", "present": "is filled in"}[op]
            v = c[op]
            return f"{c['column']} {words}" + ("" if op in UNARY else f" {', '.join(map(str, v)) if op == 'in' else v}")
        when = " while " + " and ".join(one(c) for c in rule["when"])

    def other(spec):
        if "value" in spec:
            return f"{spec['value']:,.10g}"
        return f"{spec['column']}" + (f" of {spec['table']}" if spec.get("table") else "")
    if rule["kind"] == "limit":
        return f"{rule['column']} of {t} is {rule['direction']} {other(rule['limit'])}{when}"
    if rule["kind"] == "later_than":
        a = parse_allowance(rule.get("allowance", 0))
        return (f"{rule['time']} of {t} is later than {other(rule['reference'])}"
                + (f" by more than {duration(a)}" if a else "") + when)
    rel = "today (the workspace clock)" if rule.get("relative_to", "clock") == "clock" else rule["relative_to"]
    return f"{rule['column']} of {t} is before {rel}{when}"


def duration(seconds: float) -> str:
    s = int(round(seconds))
    d, s = divmod(s, 86400)
    h, s = divmod(s, 3600)
    m, s = divmod(s, 60)
    parts = [f"{d} day{'s' if d != 1 else ''}" if d else "", f"{h} h" if h else "", f"{m} min" if m else "",
             f"{s} s" if s and not d and not h else ""]
    return " ".join(p for p in parts if p) or "0"


# ------------------------------------------------------------------ against the data
def _schema(con) -> dict:
    out = {}
    for (name,) in con.execute("SELECT name FROM sqlite_master WHERE type='table'"):
        if not name.startswith("_pa_") and not name.startswith("sqlite_"):
            out[name] = [r[1] for r in con.execute(f'PRAGMA table_info("{name}")')]
    return out


def _need(schema: dict, table: str, column: str, rid: str, what: str) -> None:
    if table not in schema:
        raise RuleError(f"rule {rid}: there is no loaded table {table!r} (tables: {', '.join(sorted(schema)) or 'none'})")
    if column not in schema[table]:
        raise RuleError(f"rule {rid}: table {table} has no column {column!r} for {what} "
                        f"(columns: {', '.join(schema[table])})")


def build_sql(rule: dict, schema: dict, as_of: dt.datetime) -> tuple[str, list]:
    """The read-only query of one rule: one row per (entity, day) with the rows that match, the worst
    value, the limit it is compared with and the first and last time."""
    rid, t = rule["id"], rule["table"]
    if t not in schema:
        raise RuleError(f"rule {rid}: there is no loaded table {t!r} (tables: {', '.join(sorted(schema)) or 'none'})")
    args: list = []
    join, where = "", []

    def col(c, what):
        _need(schema, t, c, rid, what)
        return f't."{c}"'

    def other(spec, what):
        nonlocal join
        if "value" in spec:
            return repr(float(spec["value"]))           # a validated number, written into the query
        if spec.get("table"):
            _need(schema, spec["table"], spec["column"], rid, what)
            on = []
            for a, b in spec["match"].items():
                _need(schema, t, a, rid, "matching")
                _need(schema, spec["table"], b, rid, "matching")
                on.append(f't."{a}" = o."{b}"')
            join = f' JOIN "{spec["table"]}" o ON ' + " AND ".join(on)
            return f'o."{spec["column"]}"'
        return col(spec["column"], what)

    kind = rule["kind"]
    if kind == "limit":
        v, lim = f"CAST({col(rule['column'], 'the value')} AS REAL)", f"CAST({other(rule['limit'], 'the limit')} AS REAL)"
        sign = ">" if rule["direction"] == "above" else "<"
        where += [f"{col(rule['column'], 'the value')} IS NOT NULL", f"TRIM({col(rule['column'], 'the value')}) <> ''",
                  f"{lim} IS NOT NULL", f"{v} {sign} {lim}"]
        worst = f"{'MAX' if sign == '>' else 'MIN'}({v})"
        limit = f"{'MIN' if sign == '>' else 'MAX'}({lim})"
        stamp = col(rule["date"], "the date") if rule.get("date") else "NULL"
    elif kind == "later_than":
        a, b = col(rule["time"], "the time"), other(rule["reference"], "the reference time")
        late = f"(julianday({a}) - julianday({b})) * 86400.0"
        where += [f"julianday({a}) IS NOT NULL", f"julianday({b}) IS NOT NULL",
                  f"{late} > {parse_allowance(rule.get('allowance', 0))!r}"]
        worst, limit = f"MAX({late})", "NULL"
        stamp = col(rule["date"], "the date") if rule.get("date") else a
    else:
        c = col(rule["column"], "the date")
        rel = rule.get("relative_to", "clock")
        if rel == "clock":
            ref = f"'{as_of.date().isoformat()}'"        # the workspace clock's day
        else:
            ref = col(rel, "the date it is compared with")
        where += [f"date({c}) IS NOT NULL", f"date({ref}) IS NOT NULL", f"date({c}) < date({ref})"]
        worst, limit = f"MAX(julianday(date({ref})) - julianday(date({c})))", "NULL"
        stamp = col(rule["date"], "the date") if rule.get("date") else (ref if rel != "clock" else "NULL")
    for c in rule.get("when") or []:
        name = col(c["column"], "a condition")
        op = next(k for k in c if k != "column")
        if op in UNARY:
            where.append(UNARY[op].format(c=name))
        elif op == "in":
            where.append(f"{name} IN ({', '.join('?' * len(c['in']))})")
            args += list(c["in"])
        else:
            where.append(f"{name} {OPS[op]} ?")
            args.append(c[op])
    per = [col(c, "grouping") for c in rule.get("per") or []]
    day = f"COALESCE(date({stamp}), '')" if stamp != "NULL" else "''"
    sel = ", ".join([*(per or ["''"]), f"{day} AS day", "COUNT(*) AS n", f"{worst} AS worst", f"{limit} AS lim",
                     f"MIN({stamp}) AS first_at", f"MAX({stamp}) AS last_at"])
    sql = (f'SELECT {sel} FROM "{t}" t{join} WHERE ' + " AND ".join(where)
           + f" GROUP BY {', '.join([*(per or []), 'day'])} ORDER BY day, {', '.join(per) or 'day'} "
           f"LIMIT {MAX_ALERTS_PER_RULE + 1}")
    return sql, args


def evaluate_rule(con, rule: dict, as_of: dt.datetime, schema: dict | None = None) -> list:
    """The matches of one rule, grouped: [{entity: {col: value}, day, rows, worst, limit, first_at, last_at}]."""
    sql, args = build_sql(rule, schema or _schema(con), as_of)
    per = rule.get("per") or []
    out = []
    for row in con.execute(sql, args):
        ent = dict(zip(per, row[:len(per)])) if per else {}
        day, n, worst, lim, first, last = row[max(len(per), 1):]
        out.append({"entity": ent, "day": day or "", "rows": int(n), "worst": worst, "limit": lim,
                    "first_at": first, "last_at": last})
    return out


def _read(warehouse, fn):
    """``fn(con)`` on the loaded tables, read through the storage layer (the address of the
    workspace's storage, or of a scratch one)."""
    from .runtime import storage as ST
    if not ST.exists(warehouse):
        raise RuleError("no data has been loaded yet: a rule is checked against the loaded tables")
    try:
        return ST.read(warehouse, fn, tables=ST.ALL, timeout_s=60)
    except ST.StorageUnavailable as ex:
        raise RuleError(f"the loaded tables cannot be read right now: {ex}") from None


def schema(warehouse) -> dict:
    """{table: [columns]} of the loaded tables ({} when nothing is loaded or readable)."""
    try:
        return _read(warehouse, _schema)
    except Exception:                                                 # noqa: BLE001  (no warehouse yet)
        return {}


def validate(rule: dict, warehouse, as_of: dt.datetime) -> dict:
    """Check one rule against the loaded data. Returns {rule, groups, rows, examples}: what it would
    raise right now. RuleError when a table or column does not exist or the query cannot run."""
    r = check_shape(rule)

    def q(con):
        schema = _schema(con)
        try:
            found = evaluate_rule(con, r, as_of, schema)
        except sqlite3.Error as ex:
            raise RuleError(f"rule {r['id']}: the data cannot be asked this: {ex}") from None
        if r["kind"] in ("later_than", "past_date"):
            c = r["time"] if r["kind"] == "later_than" else r["column"]
            fn = "julianday" if r["kind"] == "later_than" else "date"
            total, ok = con.execute(f'SELECT COUNT("{c}"), COUNT({fn}("{c}")) FROM "{r["table"]}" '
                                    f'WHERE TRIM("{c}") <> \'\'').fetchone()
            if total and not ok:
                raise RuleError(f"rule {r['id']}: the values of {c} in {r['table']} are not dates or times "
                                "(they must be written like 2026-08-14 or 2026-08-14T09:30:00)")
        return found
    found = _read(warehouse, q)
    return {"rule": r, "groups": len(found), "rows": sum(f["rows"] for f in found), "examples": found[:5]}


def evaluate(warehouse, rules: list, as_of: dt.datetime) -> dict:
    """{rule id: [match, ...]} for every rule, read-only (a rule that cannot run: {"error": ...})."""
    out: dict = {}
    if not rules:
        return out
    from .runtime import storage as ST

    def q(con):
        schema = _schema(con)
        res = {}
        for r in rules:
            try:
                res[r["id"]] = evaluate_rule(con, r, as_of, schema)
            except (RuleError, sqlite3.Error) as ex:
                res[r["id"]] = {"error": str(ex)}
        return res
    return ST.read(warehouse, q, tables=ST.ALL, timeout_s=60)


# ------------------------------------------------------------------ changing the rules
def add_rule(workspace_root, rule: dict, warehouse, as_of: dt.datetime, decided: dict, replace: bool = False) -> dict:
    """Add (or, with `replace`, change) a rule: validated against the loaded data, versioned, logged."""
    doc = load(workspace_root)
    checked = validate(rule, warehouse, as_of)
    r = checked["rule"]
    old = next((x for x in doc["rules"] if x["id"] == r["id"]), None)
    if old is not None and not replace:
        raise RuleError(f"there is already a rule {r['id']!r}: change it, or choose another id")
    if old == r:
        raise RuleError(f"rule {r['id']} already says exactly this")
    doc["rules"] = [x for x in doc["rules"] if x["id"] != r["id"]] + [r]
    new = _save(workspace_root, doc, decided,
                f"{'changed' if old else 'added'} rule {r['id']} (“{r['name']}”): alert when {describe(r)}; "
                f"{TREATMENT_LABEL[r['treatment']]}")
    return {**checked, "version": new["version"], "changed": old is not None}


def remove_rule(workspace_root, rule_id: str, decided: dict) -> dict:
    doc = load(workspace_root)
    old = next((x for x in doc["rules"] if x["id"] == rule_id), None)
    if old is None:
        raise RuleError(f"there is no rule {rule_id!r}")
    doc["rules"] = [x for x in doc["rules"] if x["id"] != rule_id]
    new = _save(workspace_root, doc, decided, f"removed rule {rule_id} (“{old['name']}”); its alerts stay on record")
    return {"version": new["version"], "rule": old}


# ------------------------------------------------------------------ alerts (state store)
def alert_id(rule_id: str, entity: dict, day: str) -> str:
    blob = json.dumps([rule_id, sorted((k, str(v)) for k, v in entity.items()), day])
    return "ba_" + hashlib.sha1(blob.encode()).hexdigest()[:14]


def text_for(rule: dict, m: dict) -> str:
    """The rule's message with what was found: {rows}, {worst}, {limit}, {day} and the `per` columns."""
    worst = m.get("worst")
    if rule["kind"] == "later_than" and isinstance(worst, (int, float)):
        worst_s = duration(worst)
    elif rule["kind"] == "past_date" and isinstance(worst, (int, float)):
        worst_s = f"{int(worst)} day{'s' if int(worst) != 1 else ''}"
    else:
        worst_s = f"{worst:,.4g}" if isinstance(worst, (int, float)) else ""
    lim = m.get("limit")
    vals = {"rows": f"{m['rows']:,}", "worst": worst_s, "day": m.get("day") or "",
            "limit": f"{lim:,.4g}" if isinstance(lim, (int, float)) else "", **{k: v for k, v in m["entity"].items()}}

    class Keep(dict):
        def __missing__(self, k):
            return "{" + k + "}"
    try:
        return str(rule["message"]).format_map(Keep(vals))
    except (ValueError, IndexError):
        return str(rule["message"])


def sync(store, rules: list, found: dict, known_rules: set | None = None) -> dict:
    """Bring the alerts in line with what the rules match now. A new match is a new alert (marked
    `existing` when its rule is evaluated for the first time: found in data already loaded). An
    alert whose rows are no longer in the data stays (only a person closes it) and says so. A closed
    alert stays closed while its rows stay; when they left the data and are in it again, the event
    has happened again and the alert is raised again.
    Returns {"raised": [alert, ...], "existing": n}."""
    now = _now()
    raised, existing = [], 0
    with store.tx() as con:
        first_time = json.loads(store.meta("business:evaluated") or "[]")
        for rule in rules:
            ms = found.get(rule["id"])
            if not isinstance(ms, list):
                continue
            is_first = rule["id"] not in first_time and (known_rules is None or rule["id"] not in known_rules)
            have = {r["alert_id"]: dict(r) for r in con.execute("SELECT * FROM business_alerts WHERE rule_id=?",
                                                                (rule["id"],))}
            now_ids = set()
            for m in ms[:MAX_ALERTS_PER_RULE]:
                aid = alert_id(rule["id"], m["entity"], m["day"])
                now_ids.add(aid)
                msg = text_for(rule, m)
                if aid in have and have[aid]["status"] == "closed" and not have[aid]["present"]:
                    # closed by a person, then no longer in the data, and now in the data again: the
                    # event has happened again. It is a new alert (told again), not the closed one
                    con.execute("UPDATE business_alerts SET rows=?, worst=?, limit_value=?, first_at=?, last_at=?, "
                                "message=?, present=1, existing=0, status='open', raised_at=?, updated_at=?, rule_name=?, "
                                "treatment=?, closed_at=NULL, closed_by=NULL, closed_via=NULL, note=NULL WHERE alert_id=?",
                                (m["rows"], m["worst"], m["limit"], m["first_at"], m["last_at"], msg, now, now,
                                 rule["name"], rule["treatment"], aid))
                    raised.append({"alert_id": aid, "rule_id": rule["id"], "rule_name": rule["name"], "message": msg,
                                   "treatment": rule["treatment"], "table": rule["table"], "entity": m["entity"],
                                   "day": m["day"], "rows": m["rows"], "again_after": have[aid]["closed_at"] or now})
                    continue
                if aid in have:
                    con.execute("UPDATE business_alerts SET rows=?, worst=?, limit_value=?, first_at=?, last_at=?, "
                                "message=?, present=1, updated_at=?, rule_name=?, treatment=? WHERE alert_id=? AND "
                                "(rows<>? OR present=0 OR message<>? OR rule_name<>? OR treatment<>?)",
                                (m["rows"], m["worst"], m["limit"], m["first_at"], m["last_at"], msg, now, rule["name"],
                                 rule["treatment"], aid, m["rows"], msg, rule["name"], rule["treatment"]))
                    continue
                con.execute("INSERT INTO business_alerts VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (aid, rule["id"], rule["name"], rule["kind"], rule["table"],
                             json.dumps(m["entity"], default=str), m["day"], m["rows"], m["worst"], m["limit"],
                             m["first_at"], m["last_at"], msg, rule["treatment"], "open", int(is_first), 1, now, now,
                             None, None, None, None))
                if is_first:
                    existing += 1
                else:
                    raised.append({"alert_id": aid, "rule_id": rule["id"], "rule_name": rule["name"], "message": msg,
                                   "treatment": rule["treatment"], "table": rule["table"], "entity": m["entity"],
                                   "day": m["day"], "rows": m["rows"]})
            gone = [a for a in have if a not in now_ids and have[a]["present"]]
            con.executemany("UPDATE business_alerts SET present=0, updated_at=? WHERE alert_id=?", [(now, a) for a in gone])
            if rule["id"] not in first_time:
                first_time.append(rule["id"])
    store.set_meta("business:evaluated", json.dumps(sorted(set(first_time))))
    return {"raised": raised, "existing": existing}


def alerts(incidents_db, status: str = "", rule_id: str = "", limit: int = 500) -> list:
    """Business alerts, newest day first (read-only)."""
    from . import state as S
    where, args = [], []
    if status:
        where.append("status=?")
        args.append(status)
    if rule_id:
        where.append("rule_id=?")
        args.append(rule_id)
    rows = S.read_only(incidents_db, "SELECT * FROM business_alerts " + ("WHERE " + " AND ".join(where) if where else "")
                       + " ORDER BY status='closed', day DESC, raised_at DESC LIMIT ?", (*args, limit))
    for r in rows:
        try:
            r["entity"] = json.loads(r.get("entity_json") or "{}")
        except ValueError:
            r["entity"] = {}
    return rows


def counts(incidents_db) -> dict:
    from . import state as S
    rows = S.read_only(incidents_db, "SELECT status, COUNT(*) AS n FROM business_alerts GROUP BY status")
    return {r["status"]: r["n"] for r in rows}


def close(store, alert_ids, note: str, decided: dict) -> int:
    """A person closes business alerts (only a person does). Returns how many were open."""
    n = 0
    with store.tx() as con:
        for aid in alert_ids:
            n += con.execute("UPDATE business_alerts SET status='closed', closed_at=?, closed_by=?, closed_via=?, note=?, "
                             "updated_at=? WHERE alert_id=? AND status='open'",
                             (decided.get("decided_at") or _now(), decided.get("decided_by", "unknown"),
                              decided.get("decided_via", "unknown"), " ".join((note or "").split()), _now(), aid)).rowcount
    return n


def open_ids(store, rule_id: str = "") -> list:
    sql = "SELECT alert_id FROM business_alerts WHERE status='open'" + (" AND rule_id=?" if rule_id else "")
    return [r["alert_id"] for r in store.query(sql, (rule_id,) if rule_id else ())]


def run(store, workspace_root, warehouse, as_of: dt.datetime, notify=None, log=lambda *_: None) -> dict:
    """Evaluate every rule on the loaded data and bring the alerts in line. ``notify(alert)`` is
    called for each new alert of a rule whose treatment is "notify" (never for what was already in
    the data when the rule was first evaluated)."""
    try:
        rules = load(workspace_root)["rules"]
    except RuleError as ex:
        log(f"business rules: {ex}")
        return {"raised": [], "existing": 0, "errors": {"rules": str(ex)}}
    from .runtime import storage as ST
    if not rules or not ST.exists(warehouse):
        return {"raised": [], "existing": 0, "errors": {}}
    found = evaluate(warehouse, rules, as_of)
    errors = {k: v["error"] for k, v in found.items() if isinstance(v, dict)}
    for k, v in errors.items():
        log(f"business rule {k} could not be evaluated: {v}")
    out = sync(store, rules, found)
    for a in out["raised"]:
        if a["treatment"] == "notify" and notify is not None:
            notify(a)
    return {**out, "errors": errors}
