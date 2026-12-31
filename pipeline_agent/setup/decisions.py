"""The few decisions only the person can make, each one an EXISTING setting with a default.

    card          what is asked                          the setting it is
    ------------  -------------------------------------  ------------------------------------------------
    late          when a file counts as late             <workspace>/thresholds.yaml, freshness.
                                                         late_tolerance_hours (detection/config.py): for
                                                         every source, or per source
    twice         the same record arrives twice          the treatment policy (treatment.py) for the kinds
                                                         duplicates.key and duplicates.row
    new_column    a new column appears in a file         the treatment policy for schema.new_column
    alerts        real-world problems to be told about   business rules (business.py), one per candidate
                                                         the person leaves switched on
    told          how to be told                         workspace.yaml alerts.enabled and
                                                         alerts.digest_time (notify_settings.py)
    see           what the person wants to see from the  a dashboard request (brief X3): drafted by the
                  data (or "Skip for now")               dashboard agent once the tables are loaded

Each option of a card is one value of that setting; an option the design shows that the system
cannot do is not offered, and the card says so in one plain line (``NOT_YET``). The default of each
card is the system's existing default, and the card shows what the data says beside it.

``apply`` is the only writer: called by the build after the person confirmed, it sets each setting
through that setting's own code (validated, versioned, logged with the person's name), and returns
what it did in plain words.
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

from pathlib import Path

import yaml

from .. import treatment as T

LATE = {"1h": "1 hour after it is due", "day": "End of the same day", "per_source": "Set it per source"}
TWICE = {T.PROPOSE: "Work out a fix that keeps one copy, and ask me to approve it",
         T.ASK: "Stop and ask me",
         T.RECORD: "Load it as it is, and tell me in the daily summary",
         T.BLOCK: "Hold the tables that use it until I decide"}
NEW_COLUMN = {T.ASK: "Ask me whether to load it",
              T.PROPOSE: "Work out how to load it, and ask me to approve",
              T.RECORD: "Ignore it: write it down and keep loading as before"}
TWICE_KINDS = ("duplicates.key", "duplicates.row")
NEW_COLUMN_KIND = "schema.new_column"
NOT_YET = {
    "twice": "Keeping one copy without asking is not available yet: nothing changes how a table is built unless you approve it.",
    "new_column": "Loading a new column without asking is not available yet, for the same reason: you approve every change.",
    "told": "Messages go by email. Other ways of reaching you are not available yet.",
}


def defaults() -> dict:
    """The decisions as they stand before the person touched them: the system's own defaults."""
    from .. import digest as D
    return {"late": {"choice": "1h", "per_source": {}},
            "twice": T.default_for(TWICE_KINDS[0]), "new_column": T.default_for(NEW_COLUMN_KIND),
            "alerts": {}, "told": {"at_once": True, "summary": True, "summary_time": D.DEFAULT_TIME, "to": ""},
            "see": {"skip": False, "questions": [], "text": "", "request": ""}}


# ------------------------------------------------------------------ what to see (brief X3, stage 4)
DATE_WORDS = ("date", "day", "time", "when", "week", "month", "started", "ended", "arrived", "at")
AMOUNT_WORDS = ("cost", "price", "amount", "euro", "eur", "dollar", "total", "minutes", "hours", "fare", "revenue",
                "quantity", "value", "weight", "distance", "duration", "count of", "number of")
KIND_WORDS = ("type", "kind", "category", "station", "region", "city", "problem", "status", "product", "supplier",
              "customer", "warehouse", "model", "reason", "channel", "carrier", "store")


def _has(text: str, words) -> bool:
    t = f" {str(text or '').lower()} "
    return any(f" {w}" in t or f"{w} " in t for w in words)


def _identifies(doc: dict, column: dict) -> bool:
    """Is this column of a proposed table an identifier of the source it comes from? (never summed)"""
    frm = column.get("from") or {}
    s = (doc.get("sources") or {}).get(frm.get("source")) or {}
    keys = [set(k) for k in (s.get("facts") or {}).get("keys") or []] + [set((s.get("understanding") or {}).get("key") or [])]
    return any(frm.get("column") in k for k in keys)


def see_suggestions(doc: dict, n: int = 8) -> list:
    """Questions a person might ask of these tables. First the ones written with the plan from what
    the person said they want to know, each naming a proposed table and columns it has (agent.py
    ``check_plan`` dropped any other); a table that is not to be built takes its questions with it.
    Without any, questions by fixed rules from the proposed tables (or, before they are worked out,
    the sources as understood), their columns' names and meanings."""
    kept = {t["id"]: {c["id"] for c in t.get("columns") or []} for t in (doc.get("plan") or {}).get("tables") or []
            if t.get("kept", True)}
    asked = [q["question"] for q in (doc.get("plan") or {}).get("questions") or []
             if set(q.get("columns") or []) <= kept.get(q.get("table"), set()) and q.get("table") in kept]
    if asked:
        return list(dict.fromkeys(asked))[:n]
    n = min(n, 6)
    things = []
    for t in (doc.get("plan") or {}).get("tables") or []:
        if t.get("kept", True):
            things.append((t["name"], [(c["name"], c.get("meaning") or "") for c in t.get("columns") or [] if not _identifies(doc, c)]))
    if not things:
        for s in (doc.get("sources") or {}).values():
            u = s.get("understanding") or {}
            if u.get("name"):
                things.append((u["name"], [(c.get("name") or k, c.get("meaning") or "") for k, c in (u.get("columns") or {}).items()]))
    from ..dashboards import questions as Q
    out = []
    for name, cols in things:
        dates = [c for c, m in cols if _has(c, DATE_WORDS) or _has(m, ("the day", "the date", "the time", "when"))]
        amounts = [c for c, m in cols if _has(c, AMOUNT_WORDS) or _has(m, AMOUNT_WORDS)]
        kinds = [c for c, m in cols if _has(c, KIND_WORDS)]
        if dates:
            out.append(Q.per_week(name))
        if amounts:
            out.append(Q.total_of(amounts[0], name, bool(dates)))
        if kinds:
            out.append(Q.most_often(kinds[0], name))
    for name, _ in things:                                   # at least three
        if len(out) >= 3:
            break
        out.append(Q.how_many(name))
    return Q.unique(out)[:n]


def clean_see(given: dict) -> tuple[dict, list]:
    """What the person wants to see, checked (brief X4, 3.1): ticked questions and their own words, or
    "Skip for now". An answer always wins over a skip flag (a page without its script may send both);
    neither is a problem, said in one plain line. What the form sent is kept by ``see_sent``."""
    from ..dashboards import agent as DA
    g = given.get("see") or {}
    picked = [" ".join(str(q).split())[:200] for q in g.get("questions") or [] if str(q).strip()][:6]
    text = " ".join(str(g.get("text") or "").split())
    skipped = {"skip": True, "questions": [], "text": "", "request": ""}
    if not g.get("shown"):                                  # a form without the question (an older page)
        return skipped, []
    request = " ".join(picked + ([text] if text else []))
    if not request:
        if g.get("skip"):
            return skipped, []
        return defaults()["see"], ["Say what you want to see from this data, or choose Skip for now."]
    why = DA.check_request(request)
    if why:
        return defaults()["see"], [f"What you want to see: {why}"]
    return {"skip": False, "questions": picked, "text": text, "request": request}, []


def see_sent(given: dict) -> dict:
    """Exactly what the form sent for "What do you want to see?" (questions ticked, own words, Skip)."""
    g = given.get("see") or {}
    return {"questions": [" ".join(str(q).split())[:200] for q in g.get("questions") or [] if str(q).strip()][:6],
            "text": " ".join(str(g.get("text") or "").split()), "skip": bool(g.get("skip"))}


def see_in_words(sent: dict, see: dict) -> str:
    """What the form sent, in words, for the setup record, and what was kept of it."""
    parts = []
    if sent.get("questions"):
        parts.append("ticked " + "; ".join(f"“{q}”" for q in sent["questions"]))
    if sent.get("text"):
        parts.append(f"own words “{sent['text']}”")
    if not parts:
        parts.append("no question ticked and no words of your own")
    parts.append("Skip for now " + ("ticked" if sent.get("skip") else "not ticked"))
    kept = ("skipped for now" if see.get("skip") else
            "your answer was kept" + (" (an answer always wins over Skip)" if sent.get("skip") else ""))
    return "Sent: " + ", ".join(parts) + ". Kept: " + kept + "."


def clean(given: dict, sources: dict, alerts: list) -> tuple[dict, list]:
    """The decisions a form sent, checked: (decisions, problems in plain words). Anything that is not
    an option of its card is a problem, never silently replaced."""
    from .. import notify_settings as NS
    d, bad = defaults(), []
    late = given.get("late") or {}
    choice = str(late.get("choice") or "1h")
    if choice not in LATE:
        bad.append("Choose when a file counts as late.")
    else:
        d["late"]["choice"] = choice
    if choice == "per_source":
        for key in sources:
            raw = str((late.get("per_source") or {}).get(key, "1")).strip().replace(",", ".")
            try:
                hours = float(raw)
                if not 0 <= hours <= 24 * 14:
                    raise ValueError
            except ValueError:
                bad.append(f"The hours for {sources[key].get('name') or key} must be a number from 0 to 336.")
                continue
            d["late"]["per_source"][key] = hours
    for card, options in (("twice", TWICE), ("new_column", NEW_COLUMN)):
        v = str(given.get(card) or d[card])
        if v not in options:
            bad.append("Choose one of the answers offered." if card == "twice" else "Choose what happens with a new column.")
        else:
            d[card] = v
    on = given.get("alerts") or {}
    d["alerts"] = {a["rule"]["id"]: bool(on.get(a["rule"]["id"], a.get("on", True))) for a in alerts}
    told = given.get("told") or {}
    d["told"]["at_once"] = bool(told.get("at_once", True))
    d["told"]["summary"] = bool(told.get("summary", True))
    try:
        t = NS.digest_value(told.get("summary_time") or d["told"]["summary_time"])
        d["told"]["summary_time"] = d["told"]["summary_time"] if t == "off" else t
    except NS.SettingError as ex:
        bad.append(str(ex))
    to = str(told.get("to") or "").strip()
    if to:
        parts = [p.strip() for p in to.split(",") if p.strip()]
        if parts and all(NS._EMAIL.fullmatch(p) for p in parts):
            d["told"]["to"] = ", ".join(parts)
        else:
            bad.append(f"“{to}” is not an email address.")
    d["see"], why = clean_see(given)
    bad += why
    return d, bad


def address(ws) -> str:
    """Who receives the emails ("" when nobody was named yet)."""
    from ..alerts.mailer import from_workspace
    said = str(getattr(from_workspace(ws), "recipient", "") or "")
    return said if "@" in said else str((ws.alerts.get("smtp") or {}).get("to") or "")


def can_send(ws) -> bool:
    from ..alerts.mailer import SmtpMailer, from_workspace
    return isinstance(from_workspace(ws), SmtpMailer)


def told_in_words(told: dict, to: str, sends: bool) -> str:
    """How the person is reached, as it really is: an email is promised only when there is an address
    and a way to send. The one wording of it (the Decide screen, the Preview and the build)."""
    want = told["summary_time"] if told.get("summary") else ""
    if not told.get("at_once") and not want:
        return "You get no emails. What needs you is on Home."
    if not told.get("at_once"):
        return "Emails are switched off, so the morning summary is not sent either. What needs you is on Home."
    what = "an email at once when something needs you" + (f", and a summary every morning at {want}" if want else ", and no morning summary")
    if not to:
        return ("No email address is set, so nothing is emailed yet: what needs you is on Home, and each message is written "
                "to the outbox on this computer. Say where to send them to get " + what + ".")
    if not sends:
        return (f"Messages are for {to}, but no mail server is set up yet, so they are written to the outbox on this computer "
                "instead of being sent. What needs you is on Home. A mail server is set under Settings › People.")
    return f"You get {what}, at {to}."


def late_by_source(ws, source_ids: dict) -> dict:
    """{source key: hours after it is due that its file counts as late}, exactly as detection reads it
    now: the declaration's own hours first, then the settings. Only sources with a due hour."""
    from ..detection import config as DC
    from ..detection.manifest import load_manifests
    cfg = DC.load_config(workspace=ws)
    specs = {s.source_id: s for m in load_manifests(ws.contracts) for s in m.sources}
    out = {}
    for key, sid in source_ids.items():
        spec = specs.get(sid)
        if spec is None or spec.cadence in ("static", "irregular"):
            continue
        out[key] = float(spec.lateness_tolerance_hours if spec.lateness_tolerance_hours is not None
                         else DC.source_config(cfg, sid)["freshness"]["late_tolerance_hours"])
    return out


def hours(h: float) -> str:
    return "1 hour" if h == 1 else f"{h:g} hours"


def late_in_words(per: dict, sources: dict) -> str:
    """"A file counts as late …", naming the sources where the hours differ."""
    groups: dict = {}
    for k, h in per.items():
        groups.setdefault(h, []).append((sources.get(k) or {}).get("name") or k)
    if not groups:
        return "No source has files that are due at a fixed time, so none can be late."
    if len(groups) == 1:
        return f"A file counts as late {hours(next(iter(groups)))} after it is due."
    return "A file counts as late: " + "; ".join(f"{', '.join(n)}, {hours(h)} after it is due"
                                                 for h, n in sorted(groups.items())) + "."


def in_words(d: dict, sources: dict, alerts: list) -> list:
    """The decisions as the person reads them back before confirming, one line each."""
    late = d["late"]
    if late["choice"] == "per_source":
        said = "; ".join(f"{sources[k].get('name') or k}: {h:g} h" for k, h in late["per_source"].items() if k in sources)
        lines = [f"A file is late: per source ({said})."]
    else:
        lines = [f"A file is late: {LATE[late['choice']].lower()}."]
    lines.append(f"The same record twice: {TWICE[d['twice']].lower()}.")
    lines.append(f"A new column: {NEW_COLUMN[d['new_column']].lower()}.")
    names = [a["rule"]["name"] for a in alerts if d["alerts"].get(a["rule"]["id"])]
    lines.append("Tell me about: " + (", ".join(names) if names else "no real-world problem for now") + ".")
    t = d["told"]
    lines.append("Reach me: " + ("by email at once when something needs me" if t["at_once"] else "no email at once")
                 + (f", and one summary every morning at {t['summary_time']}" if t["summary"] else ", and no morning summary")
                 + (f", at {t['to']}." if t.get("to") else "."))
    see = d.get("see") or {"skip": True}
    lines.append(f"What I want to see: {see['request']} (a dashboard is drafted for me once the tables are loaded)."
                 if not see.get("skip") else "What I want to see: skipped for now (I can ask under Dashboards later).")
    return lines


# ------------------------------------------------------------------ applying them
def late_hours(choice: str, available_after_hours, typed=None) -> float | None:
    """The tolerance, in hours after a file is due, a choice means for one source (None: the
    package default applies and nothing is written)."""
    if choice == "per_source":
        return None if typed is None else float(typed)
    if choice == "day":
        after = float(available_after_hours or 0)
        return round(24.0 - (after % 24.0), 2)           # from the hour it is due to the end of that day
    return None


def _set_thresholds(ws, per_source: dict) -> list:
    """Write freshness.late_tolerance_hours per source into thresholds.yaml (validated by the
    detection settings' own rules); returns the source ids written."""
    from ..detection import config as DC
    f = Path(ws.thresholds)
    try:
        doc = yaml.safe_load(f.read_text()) or {}
    except (OSError, yaml.YAMLError):
        doc = {}
    head = "".join(ln + "\n" for ln in (f.read_text().splitlines() if f.is_file() else []) if ln.startswith("#"))
    srcs = doc.setdefault("sources", {})
    for sid, hours in per_source.items():
        srcs.setdefault(sid, {}).setdefault("freshness", {})["late_tolerance_hours"] = float(hours)
    errors = DC.validate_thresholds(doc, DC._yaml(DC.DEFAULTS_FILE))
    if errors:
        raise ValueError("; ".join(errors))
    tmp = f.with_suffix(".yaml.tmp")
    tmp.write_text(head + yaml.safe_dump(doc, sort_keys=False))
    tmp.replace(f)
    return sorted(per_source)


def apply(ws, d: dict, decided: dict, source_ids: dict, sources: dict, alerts: list, tables_built: set,
          set_notification=None, as_of=None) -> list:
    """Set every decision through its setting's own code. ``source_ids``: {source key: the id its
    contract gives it}; ``tables_built``: the ready tables that exist now. Returns
    [{"card", "ok", "said"}]: what was set, or why one could not be, in plain words."""
    from .. import business as B
    from .. import notify_settings as NS
    from ..contracts import shared as SH
    out = []

    def done(card, said, ok=True):
        out.append({"card": card, "ok": ok, "said": said})

    # ---- late
    declared = {}
    for p in sorted(Path(ws.contracts).glob("*.yaml")):
        try:
            for s in (SH.load(p) or {}).get("sources") or []:
                if isinstance(s, dict) and s.get("id"):
                    declared[str(s["id"])] = s.get("schedule") or {}
        except Exception:                                 # noqa: BLE001
            continue
    late, hours, own = d["late"], {}, []
    for key, sid in source_ids.items():
        sch = declared.get(sid) or {}
        if sch.get("cadence") in (None, "static", "irregular"):        # nothing is due at a fixed hour
            continue
        h = late_hours(late["choice"], sch.get("available_after_hours"), late["per_source"].get(key))
        if h is None:
            continue
        if sch.get("lateness_tolerance_hours") is not None:
            own.append(sources.get(key, {}).get("name") or sid)
        hours[sid] = h
    try:
        if hours:
            _set_thresholds(ws, hours)
        try:
            said = late_in_words(late_by_source(ws, source_ids), sources)      # read back, as detection reads it
        except Exception:                                 # noqa: BLE001  (contracts that do not load as a set)
            said = ("When a file counts as late is set for " + ", ".join(
                f"{sources.get(k, {}).get('name') or sid} ({hours[sid]:g} h after it is due)"
                for k, sid in source_ids.items() if sid in hours) + ".") if hours else "No lateness was changed."
        done("late", said + (f" {', '.join(own)} keep the lateness their own description states." if own else ""))
    except (ValueError, OSError) as ex:
        done("late", f"When a file counts as late could not be set: {ex}", False)

    # ---- the treatment policy
    try:
        pol = T.load(ws.root)
        for kind, want in [(k, d["twice"]) for k in TWICE_KINDS] + [(NEW_COLUMN_KIND, d["new_column"])]:
            if pol.kinds.get(kind, T.default_for(kind)) != want:
                pol = T.set_treatment(ws.root, kind, want, decided, contracts_dir=ws.contracts)
        done("twice", f"The same record twice: {TWICE[d['twice']].lower()}.")
        done("new_column", f"A new column: {NEW_COLUMN[d['new_column']].lower()}.")
    except (T.PolicyError, ValueError, OSError) as ex:
        done("twice", f"The rules for repeated records and new columns could not be set: {ex}", False)

    # ---- how the person is told
    try:
        from .. import workspace as W
        now_cfg = W.load(ws.root).alerts
        change = set_notification or (lambda key, value: NS.change(ws.root, key, value, decided))
        if bool(now_cfg.get("enabled", True)) != bool(d["told"]["at_once"]):
            change("enabled", bool(d["told"]["at_once"]))
        want = d["told"]["summary_time"] if d["told"]["summary"] else "off"
        if str(now_cfg.get("digest_time", "")).strip().strip('"') != want:
            change("digest_time", want)
        if d["told"].get("to"):
            NS.change_mail(ws.root, "to", d["told"]["to"], decided)
        ws_now = W.load(ws.root)
        done("told", told_in_words(d["told"], address(ws_now), can_send(ws_now)))
    except (NS.SettingError, OSError, ValueError) as ex:
        done("told", f"How you are told could not be set: {ex}", False)

    # ---- business rules: only on tables that exist now, checked against the loaded data
    import datetime as dt
    have = {x["id"] for d_ in [B.load(ws.root)] for x in [*d_["rules"], *(o["rule"] for o in d_["offered"])]}
    from . import howmany as HM
    most = HM.limits()["ask_beyond"]
    for a in alerts:
        rule = a["rule"]
        if not d["alerts"].get(rule["id"]):
            continue
        if rule["table"] not in tables_built:
            try:
                B.wait_for_table(ws.root, rule, decided, seen=a.get("would") is not None)
                done("alerts", f"“{rule['name']}” is kept: it is switched on by itself as soon as its table is built.", False)
            except (B.RuleError, ValueError, OSError) as ex:
                done("alerts", f"“{rule['name']}” is not switched on: its table was not built ({ex}).", False)
            continue
        if rule["id"] in have:
            continue
        try:
            now = as_of or dt.datetime.now()
            if a.get("would") is None:                    # nobody could say its number when it was ticked: it is said now
                got = B.validate(rule, ws.warehouse, now)
                if got["groups"] > most:
                    B.offer(ws.root, rule, got, decided)
                    done("alerts", f"“{rule['name']}” is not switched on yet: on the data loaded now it would raise {got['groups']:,} "
                                   "alerts, and that could not be known when you ticked it. On Rules, under Business alerts, you switch "
                                   "it on or leave it out.", False)
                    continue
            got = B.add_rule(ws.root, rule, ws.warehouse, now, decided)
            done("alerts", f"“{rule['name']}” is switched on. In the data loaded now it raises {_count(got['groups'], 'alert')} "
                           f"({_count(got['rows'], 'row')}).")
        except (B.RuleError, ValueError, OSError) as ex:
            done("alerts", f"“{rule['name']}” could not be switched on: {ex}", False)
    return out


def limit_basis(alert: dict, table: dict, sources: dict) -> str:
    """Where an alert's limit comes from, said with what the data shows: the real range of the
    column the limit is put on (from the profile), when that column is carried from a source."""
    rule = alert["rule"]
    col = rule.get("column") if rule["kind"] in ("limit", "past_date") else rule.get("time")
    c = next((x for x in table["columns"] if x["id"] == col), None)
    frm = (c or {}).get("from")
    fact = next((x for x in ((sources.get((frm or {}).get("source")) or {}).get("facts") or {}).get("columns") or []
                 if x["name"] == frm.get("column")), None) if frm else None
    seen = ""
    if fact and fact.get("min") is not None and fact.get("max") is not None:
        seen = f"In the files I read, {c['name'].lower()} goes from {fact['min']} to {fact['max']}."
    elif fact and fact.get("examples"):
        seen = f"In the files I read, {c['name'].lower()} looks like {', '.join(fact['examples'][:2])}."
    elif c is not None and frm is None:
        seen = f"{c['name']} is worked out when the table is built, so its range is known after the first load."
    limit = rule.get("limit") or {}
    if rule["kind"] == "limit" and "value" in limit:
        what = f"The limit of {limit['value']:g} is my suggestion"
    elif rule["kind"] == "limit":
        what = "The limit is taken from your own data, row by row"
    elif rule["kind"] == "later_than":
        what = "It compares two times in your own data"
    else:
        what = "It compares a date in your data with today"
    return f"{what}{': ' + alert['why'] if alert.get('why') else '.'} {seen}".strip()
