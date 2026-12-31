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

What was in the data when a rule was first evaluated is listed as such and summarised once, by kind,
in the next daily summary. Anything that appears after that reaches the person (``tell``): one email
for each alert of a ``notify`` rule, one email together for the others of the same pass. An alert whose
row is no longer in the data closes by itself and says so. ``details`` is the one wording of what,
where, when and how much, on every page and in every email.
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
TREATMENT_LABEL = {"record": "tell me of new ones together, and list them in the daily summary",
                   "notify": "email me at once, one by one"}
ITSELF = "the system"                      # who closed an alert whose row left the data
MAX_ABOUT = 3                              # how many describing values of the row an alert carries
OPS = {"is": "=", "is_not": "<>", "above": ">", "below": "<", "at_least": ">=", "at_most": "<="}
UNARY = {"empty": "({c} IS NULL OR TRIM({c}) = '')", "present": "({c} IS NOT NULL AND TRIM({c}) <> '')"}
ID_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RULE_KEYS = {"id", "name", "kind", "table", "message", "treatment", "per", "date", "when",
             "column", "direction", "limit", "time", "reference", "allowance", "relative_to"}
# Every event of a rule is counted; this many, the NEWEST, are kept one by one. What is beyond is said with its
# number wherever alerts are shown or counted (``beyond``: "the newest N of M"; brief X8)
MAX_ALERTS_PER_RULE = 20000


class Matches(list):
    """The newest matches of a rule (at most MAX_ALERTS_PER_RULE), and how many matches and rows there are in all."""
    total = 0
    all_rows = 0


READS = re.compile(r"^[^\W\d_][^_]*[a-z]{3}")          # a value that reads as words, not as a code or a date


# a column that says how a thing stands or how it is counted, not which thing it is or where
_NOT_WHERE = {"status", "state", "priority", "level", "unit", "uom", "currency", "country", "result", "method", "flag", "phase", "stage",
              "note", "notes", "comment", "comments", "remark", "remarks", "description", "instruction", "instructions",
              "requirement", "requirements", "condition", "conditions"}
# a column that names a place; a person who took part; a party to the deal
_PLACE = {"warehouse", "zone", "room", "location", "site", "store", "shop", "branch", "depot", "dock", "station", "city", "region",
          "area", "address", "vehicle", "building", "floor", "plant", "office", "facility", "hub", "place", "hall", "district"}
_PERSON = {"contact", "person", "buyer", "driver", "manager", "operator", "user", "agent", "by", "owner", "employee", "staff",
           "phone", "email", "approver", "clerk", "picker"}
_PARTY = {"customer", "client", "supplier", "vendor", "carrier", "company", "manufacturer", "partner"}


def _says_where(column: str) -> bool:
    return not _NOT_WHERE & set(re.split(r"[^a-z0-9]+", str(column).lower()))


def _tells(column: str) -> int:
    """What a describing column is about: 0 the thing itself, 1 the place, 2 a party to it, 9 nothing to say here."""
    words = set(re.split(r"[^a-z0-9]+", re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", str(column)).lower()))
    if words & (_NOT_WHERE | _PERSON):
        return 9
    return 1 if words & _PLACE else 2 if words & _PARTY else 0


class RuleError(ValueError):
    """A rule a person can fix: the message says what is wrong."""


def folder(workspace_root) -> Path:
    return Path(workspace_root) / "business"


# ------------------------------------------------------------------ the rules file
def load(workspace_root) -> dict:
    """{version, rules: [rule, ...]} as written (an absent file: no rules)."""
    p = folder(workspace_root) / FILE
    if not p.exists():
        return {"version": 0, "rules": [], "offered": [], "waiting": []}
    try:
        doc = yaml.safe_load(p.read_text()) or {}
    except (OSError, yaml.YAMLError) as ex:
        raise RuleError(f"{p} cannot be read: {ex}") from None
    if not isinstance(doc, dict) or not isinstance(doc.get("rules", []), list):
        raise RuleError(f"{p} must hold `rules:` as a list")
    return {"version": int(doc.get("version") or 0), "rules": [check_shape(r) for r in doc.get("rules") or []],
            "offered": [{**o, "rule": check_shape(o["rule"])} for o in doc.get("offered") or [] if isinstance(o, dict) and o.get("rule")],
            "waiting": [{**o, "rule": check_shape(o["rule"])} for o in doc.get("waiting") or [] if isinstance(o, dict) and o.get("rule")]}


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
    new = {"version": int(doc.get("version") or 0) + 1, "rules": doc["rules"],
           **({"offered": doc["offered"]} if doc.get("offered") else {}),
           **({"waiting": doc["waiting"]} if doc.get("waiting") else {})}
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


def describe(rule: dict, words=None) -> str:
    """What a rule watches, for a person. With ``words`` (names.Names) tables and columns are called by
    their friendly names (the everyday pages); without, by their ids (the engineer's pages)."""
    from .dashboard.ui import words as W
    if words is not None:
        def col(c, table):
            return W.name(c, words.column("table", table, c))
        named = {**rule, "table": W.name(rule["table"], words.name("table", rule["table"]))}
        for k in ("column", "time"):
            if rule.get(k):
                named[k] = col(rule[k], rule["table"])
        if rule.get("relative_to", "clock") != "clock":
            named["relative_to"] = col(rule["relative_to"], rule["table"])
        for k in ("limit", "reference"):
            if (rule.get(k) or {}).get("column"):
                t2 = rule[k].get("table")
                named[k] = {**rule[k], "column": col(rule[k]["column"], t2 or rule["table"]),
                            **({"table": W.name(t2, words.name("table", t2))} if t2 else {})}
        named["when"] = [{**c, "column": col(c["column"], rule["table"])} for c in rule.get("when") or []]
        return describe(named)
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


def _day(v) -> str:
    """A date or a time as a person writes it ("" when it is neither)."""
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2}).*)?", str(v or "").strip())
    if not m:
        return ""
    try:
        d = dt.date(int(m[1]), int(m[2]), int(m[3]))
    except ValueError:
        return ""
    clock = f" {m[4]}:{m[5]}" if m[4] and (m[4], m[5]) != ("00", "00") else ""
    return f"{d.day} {d:%B %Y}{clock}"


def details(a: dict, rule: dict | None = None, words=None) -> str:
    """What happened, where, when and how much: the one wording of a business alert, for every page
    and every email. ``a``: an alert as stored; ``rule``: its rule (None once it was removed);
    ``words``: names.Names."""
    from .dashboard.ui import words as W

    def col(c):
        return W.name(c, words.column("table", a.get("table_name") or a.get("table") or "", c) if words else "")
    ent, about = a.get("entity") or {}, a.get("about") or {}
    said = " ".join(str(a.get("message") or "").split())
    # what it is about, one place by its name (not its code too), the date, the measured value (brief X7, 4.2)
    def first(kind):
        return next((str(v) for c, v in about.items() if _tells(c) == kind), "")
    place, thing = first(1), first(0) or first(2)
    ids = [(k, v) for k, v in ent.items() if not _day(v) and v not in (None, "")]
    own = [(k, v) for k, v in ids if _tells(k) != 1 and str(v) != thing][:2]
    if not place:                                          # no name of the place is known: its own code, once
        own += [(k, v) for k, v in ids if _tells(k) == 1][:1]
    own = [f"{col(k)} {v}" for k, v in own if not re.search(rf"(?<!\w){re.escape(str(v))}(?!\w)", said)]
    where = [x for x in (thing, *own, place) if thing] or [place, *own]
    where = [x for x in where if x and x not in said]
    days = [_day(v) for v in ent.values() if _day(v)]
    if not days and a.get("day"):
        days = [_day(a["day"]) or str(a["day"])]
    worst, lim, kind, r = a.get("worst"), a.get("limit_value", a.get("limit")), a.get("kind") or (rule or {}).get("kind"), rule or {}
    much = ""
    if isinstance(worst, (int, float)):
        if kind == "later_than":
            much = f"{duration(worst)} late"
        elif kind == "past_date":
            much = f"{int(worst)} day{'s' if int(worst) != 1 else ''} past " + (col(r["column"]).lower() if r.get("column") else "its date")
        else:
            much = (f"{col(r['column'])} " if r.get("column") else "") + f"{worst:,.6g}"
            if isinstance(lim, (int, float)):
                lc = (r.get("limit") or {}).get("column")
                much += f" ({W.name(lc, words.column('table', r['limit'].get('table') or r.get('table'), lc) if words else '').lower()} {lim:,.6g})" \
                    if lc else f" (the limit is {lim:,.6g})"
    if int(a.get("rows") or 1) > 1:
        much += f", in {int(a['rows']):,} records"
    place = ", ".join(x for x in where + days if x)
    more = ": ".join(x for x in (place, much) if x)
    return f"{said} {more}." if more else said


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
    told = {*(rule.get("per") or []), rule.get("column"), rule.get("time"), rule.get("date"), *(c["column"] for c in rule.get("when") or [])}
    describing = [c for c in schema[t] if c not in told][:30] if per else []
    # (the count of every group: a window over the grouped rows, worked out before the limit)
    sel = ", ".join([*(per or ["''"]), f"{day} AS day", "COUNT(*) AS n", f"{worst} AS worst", f"{limit} AS lim",
                     f"MIN({stamp}) AS first_at", f"MAX({stamp}) AS last_at", "COUNT(*) OVER () AS every", "SUM(COUNT(*)) OVER () AS every_row",
                     *(f'CASE WHEN MIN(t."{c}") = MAX(t."{c}") AND COUNT(t."{c}") = COUNT(*) THEN MIN(t."{c}") END AS "about:{c}"'
                       for c in describing)])
    sql = (f'SELECT {sel} FROM "{t}" t{join} WHERE ' + " AND ".join(where)
           + f" GROUP BY {', '.join([*(per or []), 'day'])} ORDER BY day DESC, {', '.join(per) or 'day'} "
           f"LIMIT {MAX_ALERTS_PER_RULE}")
    return sql, args


def _said(column: str, value: str, row: dict) -> str:
    """A describing value as a person reads it: "warehouse_zone" is a kind of place, so it is said with the
    place itself when the row names it (location_type with location_id): "Warehouse zone WH-01-Z2"."""
    from .dashboards.fmt import category
    said = category(value)
    stem = re.sub(r"_(?:type|kind|category)$", "", column)
    which = "" if stem == column else next((row[c] for c in (f"{stem}_name", stem, f"{stem}_id", f"{stem}_code") if row.get(c)), "")
    return f"{said} {which}" if which else said


def evaluate_rule(con, rule: dict, as_of: dt.datetime, schema: dict | None = None) -> list:
    """The newest matches of one rule, grouped, with how many there are in all (``Matches``): [{entity: {col: value}, day, rows, worst, limit, first_at, last_at}]."""
    sql, args = build_sql(rule, schema or _schema(con), as_of)
    per = rule.get("per") or []
    out = Matches()
    cur = con.execute(sql, args)
    named = [d[0].removeprefix("about:") for d in cur.description[max(len(per), 1) + 8:]]
    for row in cur:
        ent = dict(zip(per, row[:len(per)])) if per else {}
        day, n, worst, lim, first, last, out.total, out.all_rows, *rest = row[max(len(per), 1):]
        # what the row says of itself in words (the room, the customer, the product): not codes or figures
        vals = {c: v for c, v in zip(named, rest) if isinstance(v, str) and v.strip() and len(v) <= 60}
        said = {c for c, v in vals.items() if READS.search(v) and _says_where(c)}
        about = {c: _said(c, vals[c], {k: v for k, v in vals.items() if k == c or k not in said}) for c in vals if c in said}
        about = {c: v for c, v in about.items()              # each thing once: a city the customer's name says already
                 if not any(k != c and v.lower() in w.lower() and (len(w) > len(v) or list(about).index(k) < list(about).index(c))
                            for k, w in about.items())}
        about = {c: v for c, v in sorted(about.items(), key=lambda x: _tells(x[0])) if _tells(c) < 9}
        if len([c for c in about if _tells(c) == 0]) > 1:    # one thing, so that the place is not cut off
            keep = next(c for c in about if _tells(c) == 0)
            about = {c: v for c, v in about.items() if _tells(c) or c == keep}
        out.append({"entity": ent, "day": day or "", "rows": int(n), "worst": worst, "limit": lim,
                    "first_at": first, "last_at": last, "about": dict(list(about.items())[:MAX_ABOUT])})
    out.sort(key=lambda m: m["day"])                         # the oldest of them first, as they happened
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
    return {"rule": r, "groups": found.total, "rows": found.all_rows, "listed": len(found), "examples": found[:5]}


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
    doc["offered"] = [o for o in doc.get("offered") or [] if o["rule"]["id"] != r["id"]]
    doc["waiting"] = [o for o in doc.get("waiting") or [] if o["rule"]["id"] != r["id"]]
    new = _save(workspace_root, doc, decided,
                f"{'changed' if old else 'added'} rule {r['id']} (“{r['name']}”): alert when {describe(r)}; "
                f"{TREATMENT_LABEL[r['treatment']]}")
    return {**checked, "version": new["version"], "changed": old is not None}


def add_or_ask(workspace_root, rule: dict, warehouse, as_of: dt.datetime, decided: dict) -> dict:
    """A rule a person writes down, new or changed: switched on, or, when it would raise more alerts on the data that is
    there than a person looks through (config.yaml alert_rules.ask_beyond), kept with its number until they say yes.
    `asked` says which. A rule that is on stays as it was until then."""
    from .setup.howmany import limits
    doc = load(workspace_root)
    exists = any(r["id"] == rule.get("id") for r in doc["rules"])
    checked = validate(rule, warehouse, as_of)
    if checked["groups"] > limits()["ask_beyond"] and checked["rule"] not in doc["rules"]:
        return {**checked, "asked": True, "version": offer(workspace_root, rule, checked, decided)["version"]}
    return {**add_rule(workspace_root, rule, warehouse, as_of, decided, replace=exists), "asked": False}


def offer(workspace_root, rule: dict, checked: dict, decided: dict) -> dict:
    """A rule a person ticked or wrote before anyone could say how many alerts it raises, and that raises many: kept
    beside the rules with its number, not evaluated, until a person takes it or leaves it."""
    doc = load(workspace_root)
    r = check_shape(rule)
    doc["waiting"] = [o for o in doc["waiting"] if o["rule"]["id"] != r["id"]]
    doc["offered"] = [o for o in doc["offered"] if o["rule"]["id"] != r["id"]] + [
        {"rule": r, "alerts": checked["groups"], "rows": checked["rows"], "at": decided.get("decided_at") or _now()}]
    return _save(workspace_root, doc, decided, f"rule {r['id']} (“{r['name']}”) is not switched on yet: it would raise "
                 f"{checked['groups']:,} alerts on the data that is loaded")


def wait_for_table(workspace_root, rule: dict, decided: dict, seen: bool = False) -> None:
    """A rule a person accepted for a table that is not there (its build failed): kept, and switched on when the table
    comes (``its_table_came``). ``seen``: its number of alerts was on the page when it was accepted."""
    doc, r = load(workspace_root), check_shape(rule)
    if any(o["rule"] == r for o in doc["waiting"]) or any(x["id"] == r["id"] for x in doc["rules"]):
        return
    doc["waiting"] = [o for o in doc["waiting"] if o["rule"]["id"] != r["id"]] + [
        {"rule": r, "seen": bool(seen), "by": decided.get("decided_by", "unknown"), "via": decided.get("decided_via", "unknown"),
         "at": decided.get("decided_at") or _now()}]
    _save(workspace_root, doc, decided, f"rule {r['id']} (“{r['name']}”) was accepted and waits for its table {r['table']}, which is not built")


def its_table_came(workspace_root, table: str, warehouse, as_of: dt.datetime | None = None) -> list:
    """The rules that waited for ``table`` are switched on now that it is loaded, as the person decided; one that would
    raise more alerts than anybody was told of is asked about first. [{"rule", "ok", "said"}]."""
    from . import clock
    from .setup.howmany import limits
    out = []
    for o in load(workspace_root)["waiting"]:
        r = o["rule"]
        if r["table"] != table:
            continue
        decided = {"decided_by": o.get("by"), "decided_via": o.get("via"), "decided_at": o.get("at")}
        now = as_of or clock.load(workspace_root).now()
        try:
            got = validate(r, warehouse, now)
            if got["groups"] > limits()["ask_beyond"] and not o.get("seen"):
                offer(workspace_root, r, got, decided)
                out.append({"rule": r, "ok": False, "said": f"“{r['name']}” is not switched on yet: it would raise {got['groups']:,} alerts. On "
                            "Rules, under Business alerts, you switch it on or leave it out."})
                continue
            add_rule(workspace_root, r, warehouse, now, decided)
            out.append({"rule": r, "ok": True, "said": f"“{r['name']}” is switched on, as it was decided before its table was there."})
        except (RuleError, ValueError, OSError) as ex:
            out.append({"rule": r, "ok": False, "said": f"“{r['name']}” still waits: {ex}"})
    return out


def leave(workspace_root, rule_id: str, decided: dict) -> dict:
    """An offered rule, or one that waits for its table, that a person does not want."""
    doc = load(workspace_root)
    for o in doc["waiting"]:
        if o["rule"]["id"] == rule_id:
            doc["waiting"] = [x for x in doc["waiting"] if x is not o]
            _save(workspace_root, doc, decided, f"left out rule {rule_id} (“{o['rule']['name']}”), which waited for its table")
            return o["rule"]
    old = next((o for o in doc["offered"] if o["rule"]["id"] == rule_id), None)
    if old is None:
        raise RuleError(f"no rule {rule_id!r} waits for an answer")
    doc["offered"] = [o for o in doc["offered"] if o is not old]
    _save(workspace_root, doc, decided, f"left out rule {rule_id} (“{old['rule']['name']}”), which would raise {old['alerts']:,} alerts")
    return old["rule"]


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
    `existing` when its rule is evaluated for the first time: found in data already loaded). An open
    alert whose rows are no longer in the data (or no longer covered, when the rule was changed) closes
    by itself, with that reason. A closed alert stays closed while its rows stay; when they left the data
    and are in it again, the event has happened again and the alert is raised again.
    Every match is counted; when a rule has more than are kept one by one, the newest are, and how many
    are not listed is recorded (``beyond``).
    Returns {"raised": [alert, ...], "existing": n, "closed": n, "beyond": {rule id: new ones not listed}}."""
    now = _now()
    raised, existing, closed = [], 0, 0
    beyond, more = json.loads(store.meta("business:beyond") or "{}"), {}
    with store.tx() as con:
        cols = [r[1] for r in con.execute("PRAGMA table_info(business_alerts)")]
        if "about_json" not in cols:                              # a store made before alerts said where
            con.execute("ALTER TABLE business_alerts ADD COLUMN about_json TEXT NOT NULL DEFAULT ''")
        shapes = json.loads(store.meta("business:shapes") or "{}")
        first_time = json.loads(store.meta("business:evaluated") or "[]")
        for rule in rules:
            ms = found.get(rule["id"])
            if not isinstance(ms, list):
                continue
            is_first = rule["id"] not in first_time and (known_rules is None or rule["id"] not in known_rules)
            have = {r["alert_id"]: dict(r) for r in con.execute("SELECT * FROM business_alerts WHERE rule_id=?",
                                                                (rule["id"],))}
            now_ids = set()
            for m in ms:
                aid = alert_id(rule["id"], m["entity"], m["day"])
                now_ids.add(aid)
                msg, about = text_for(rule, m), json.dumps(m.get("about") or {}, ensure_ascii=False)
                told = {"alert_id": aid, "rule_id": rule["id"], "rule_name": rule["name"], "message": msg, "kind": rule["kind"],
                        "treatment": rule["treatment"], "table": rule["table"], "entity": m["entity"], "about": m.get("about") or {},
                        "day": m["day"], "rows": m["rows"], "worst": m["worst"], "limit": m["limit"]}
                if aid in have and have[aid]["status"] == "closed" and not have[aid]["present"]:
                    # closed by a person, then no longer in the data, and now in the data again: the
                    # event has happened again. It is a new alert (told again), not the closed one
                    con.execute("UPDATE business_alerts SET rows=?, worst=?, limit_value=?, first_at=?, last_at=?, "
                                "message=?, present=1, existing=0, status='open', raised_at=?, updated_at=?, rule_name=?, "
                                "treatment=?, about_json=?, closed_at=NULL, closed_by=NULL, closed_via=NULL, note=NULL WHERE alert_id=?",
                                (m["rows"], m["worst"], m["limit"], m["first_at"], m["last_at"], msg, now, now,
                                 rule["name"], rule["treatment"], about, aid))
                    raised.append({**told, "again_after": have[aid]["closed_at"] or now})
                    continue
                if aid in have:
                    con.execute("UPDATE business_alerts SET rows=?, worst=?, limit_value=?, first_at=?, last_at=?, "
                                "message=?, present=1, updated_at=?, rule_name=?, treatment=?, about_json=? WHERE alert_id=? AND "
                                "(rows<>? OR present=0 OR message<>? OR rule_name<>? OR treatment<>? OR about_json<>? OR worst IS NOT ?)",
                                (m["rows"], m["worst"], m["limit"], m["first_at"], m["last_at"], msg, now, rule["name"],
                                 rule["treatment"], about, aid, m["rows"], msg, rule["name"], rule["treatment"], about, m["worst"]))
                    continue
                con.execute("INSERT INTO business_alerts VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (aid, rule["id"], rule["name"], rule["kind"], rule["table"],
                             json.dumps(m["entity"], default=str), m["day"], m["rows"], m["worst"], m["limit"],
                             m["first_at"], m["last_at"], msg, rule["treatment"], "open", int(is_first), 1, now, now,
                             None, None, None, None, about))
                if is_first:
                    existing += 1
                else:
                    raised.append(told)
            shape = hashlib.sha1(json.dumps({k: v for k, v in rule.items() if k not in ("name", "message", "treatment")},
                                            sort_keys=True, default=str).encode()).hexdigest()[:12]
            # an alert not among the matches is gone from the data. When only the newest were looked at, that can be
            # said of those younger than the oldest of them; the older ones stay as they are and are counted
            total = max(getattr(ms, "total", 0), len(ms))
            changed = shapes.get(rule["id"], shape) != shape
            since = ms[0]["day"] if total > len(ms) and not changed else None
            why = ("The rule was changed and no longer covers this." if changed else
                   "What it was about is no longer in the data.")
            gone = [a for a in have if a not in now_ids and (have[a]["present"] or have[a]["status"] == "open")
                    and (since is None or str(have[a]["day"] or "") > since)]
            con.executemany("UPDATE business_alerts SET present=0, updated_at=? WHERE alert_id=?", [(now, a) for a in gone])
            for a in gone:
                closed += con.execute("UPDATE business_alerts SET status='closed', closed_at=?, closed_by=?, closed_via='data', "
                                      "note=? WHERE alert_id=? AND status='open'", (now, ITSELF, why, a)).rowcount
            gone_ = set(gone)
            older = sum(1 for a in have if a not in now_ids and have[a]["present"] and a not in gone_) if since is not None else 0
            left, had = max(0, total - len(ms) - older), int((beyond.get(rule["id"]) or {}).get("events", 0))
            if left > had and not is_first:
                more[rule["id"]] = left - had
            beyond[rule["id"]] = {"events": left, "name": rule["name"],      # "closed": of these, closed by a person
                                  "closed": min(left, int((beyond.get(rule["id"]) or {}).get("closed", 0)))}
            shapes[rule["id"]] = shape
            if rule["id"] not in first_time:
                first_time.append(rule["id"])
    store.set_meta("business:evaluated", json.dumps(sorted(set(first_time))))
    keep = {r["id"] for r in rules}
    store.set_meta("business:beyond", json.dumps({k: v for k, v in beyond.items() if k in keep and v["events"]}, sort_keys=True))
    store.set_meta("business:shapes", json.dumps(shapes, sort_keys=True))
    return {"raised": raised, "existing": existing, "closed": closed, "beyond": more}


def beyond(incidents_db) -> dict:
    """{rule id: how many open events its rule matches that are counted but not listed one by one}. Only rules
    with more events than are kept (MAX_ALERTS_PER_RULE) are in it."""
    from . import state as S
    got = S.read_only(incidents_db, "SELECT value FROM meta WHERE key='business:beyond'")
    try:
        every = json.loads(got[0]["value"]) if got else {}
        return {k: n for k, v in every.items() if (n := int(v["events"]) - int(v.get("closed", 0))) > 0}
    except (ValueError, KeyError, TypeError):
        return {}


def of_all(listed: int, more: int) -> str:
    """"5,332", or "the newest 5,000 of 6,830" when not every one is listed: the one way it is said."""
    return f"the newest {listed:,} of {listed + more:,}" if more else f"{listed:,}"


def alerts(incidents_db, status: str = "", rule_id: str = "", limit: int = 500) -> list:
    """Business alerts, the ones raised last first (read-only)."""
    from . import state as S
    where, args = [], []
    if status:
        where.append("status=?")
        args.append(status)
    if rule_id:
        where.append("rule_id=?")
        args.append(rule_id)
    rows = S.read_only(incidents_db, "SELECT * FROM business_alerts " + ("WHERE " + " AND ".join(where) if where else "")
                       + " ORDER BY status='closed', raised_at DESC, existing, day DESC, last_at DESC, entity_json DESC LIMIT ?", (*args, limit))
    for r in rows:
        try:
            r["entity"] = json.loads(r.get("entity_json") or "{}")
        except ValueError:
            r["entity"] = {}
        try:
            r["about"] = json.loads(r.get("about_json") or "{}")
        except ValueError:
            r["about"] = {}
    return rows


def by_kind(items: list, more: dict | None = None) -> list:
    """Alerts one entry per rule, the rule with the newest first: [{"rule_id", "name", "open", "new",
    "newest": [alert], "at", "listed", "more"}] ("new": raised after its rule was first evaluated;
    ``more``: what ``beyond`` gives: "open" counts those too, "listed" does not)."""
    out: dict = {}
    for a in items:
        g = out.setdefault(a.get("rule_id"), {"rule_id": a.get("rule_id"), "name": a.get("rule_name") or "A business alert",
                                              "open": 0, "new": 0, "newest": [], "at": ""})
        g["open"] += 1
        g["new"] += not a.get("existing")
        g["at"] = max(g["at"], str(a.get("raised_at") or ""))
        if len(g["newest"]) < 3:
            g["newest"].append(a)
    for rid, g in out.items():
        g["listed"], g["more"] = g["open"], int((more or {}).get(rid, 0))
        g["open"] += g["more"]
    return sorted(out.values(), key=lambda g: (bool(g["new"]), g["at"]), reverse=True)


TOLD_PER_KIND = 12


def tell(store, raised: list, rules: list, words=None, beyond: dict | None = None) -> int:
    """New alerts reach the person (each decided once; the alerter delivers): an email for each alert of
    a "notify" rule, one email together for the rest of the pass, by kind with counts. ``beyond``: {rule id:
    how many more there are that are not listed one by one}. How many emails."""
    if not raised:
        return 0
    rule = {r["id"]: r for r in rules}
    n = 0

    def add(key, **payload):
        return store.add_alert_intent(f"notice:{key}", 1, "notice", "NOTICE", {
            "trigger": "NOTICE", "did": "Nothing: this happened in the real world and is not a data error. The data was "
            "loaded as delivered and nothing was changed.",
            "can": "Look at it and close it when it has been dealt with.", **payload})
    for a in [x for x in raised if x["treatment"] == "notify"]:
        where = ", ".join([*map(str, a["about"].values()), *(f"{k} {v}" for k, v in a["entity"].items())][:3])
        n += add(f"ba:{a['alert_id']}" + (f":{a['again_after']}" if a.get("again_after") else ""),
                 why="a business rule you asked to be told about at once matched", title=f"Business alert: {a['rule_name']}",
                 where=" ".join(x for x in (where, a["day"]) if x), seen=details(a, rule.get(a["rule_id"]), words),
                 link=f"/activity?show=business&rule={a['rule_id']}")
    rest = [x for x in raised if x["treatment"] != "notify"]
    if rest:
        kinds = by_kind([{**a, "existing": 0} for a in rest], beyond)
        lines = []
        for k in kinds:
            mine = [a for a in rest if a["rule_id"] == k["rule_id"]]
            lines += [f"{k['name']}: {details(a, rule.get(a['rule_id']), words)}" for a in mine[:TOLD_PER_KIND]]
            if k["open"] > TOLD_PER_KIND:
                lines.append(f"{k['name']}: and {k['open'] - TOLD_PER_KIND:,} more like these."
                             + (f" Only the newest {MAX_ALERTS_PER_RULE:,} are listed one by one." if k["more"] else ""))
        said = ", ".join(f"{k['name']} ({k['open']:,})" for k in kinds)
        one = rest[0]
        key = hashlib.sha1(json.dumps(sorted(a["alert_id"] + str(a.get("again_after") or "") for a in rest)).encode()).hexdigest()[:14]
        n += add(f"ba-new:{key}", why="something new happened in your business since the last look",
                 title=f"New in your business: {said}" if len(rest) > 1 else f"New in your business: {one['rule_name']}",
                 seen=said if len(rest) > 1 else details(one, rule.get(one["rule_id"]), words), lines=lines if len(rest) > 1 else [],
                 link="/activity?show=business" + (f"&rule={kinds[0]['rule_id']}" if len(kinds) == 1 else ""))
    return n


def counts(incidents_db) -> dict:
    from . import state as S
    rows = S.read_only(incidents_db, "SELECT status, COUNT(*) AS n FROM business_alerts GROUP BY status")
    out, more = {r["status"]: r["n"] for r in rows}, sum(beyond(incidents_db).values())
    return {**out, "open": out.get("open", 0) + more} if more else out      # those not listed one by one are open too


def close(store, alert_ids, note: str, decided: dict, rule_id: str = "") -> int:
    """A person closes business alerts (only a person does). Returns how many were open. ``rule_id``: every
    open one of this rule is closed, those too that are counted and not listed one by one."""
    n = 0
    if rule_id:
        every = json.loads(store.meta("business:beyond") or "{}")
        if rule_id in every:
            n += int(every[rule_id]["events"]) - int(every[rule_id].get("closed", 0))
            every[rule_id]["closed"] = int(every[rule_id]["events"])
            store.set_meta("business:beyond", json.dumps(every, sort_keys=True))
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


def run(store, workspace_root, warehouse, as_of: dt.datetime, log=lambda *_: None) -> dict:
    """Evaluate every rule on the loaded data, bring the alerts in line, and tell the person of the new
    ones (never of what was already in the data when a rule was first evaluated)."""
    try:
        rules = load(workspace_root)["rules"]
    except RuleError as ex:
        log(f"business rules: {ex}")
        return {"raised": [], "existing": 0, "closed": 0, "errors": {"rules": str(ex)}}
    from .runtime import storage as ST
    if not rules or not ST.exists(warehouse):
        return {"raised": [], "existing": 0, "closed": 0, "errors": {}}
    found = evaluate(warehouse, rules, as_of)
    errors = {k: v["error"] for k, v in found.items() if isinstance(v, dict)}
    for k, v in errors.items():
        log(f"business rule {k} could not be evaluated: {v}")
    out = sync(store, rules, found)
    from . import names as N
    tell(store, out["raised"], rules, N.load(Path(workspace_root) / "contracts"), out["beyond"])
    return {**out, "errors": errors}
