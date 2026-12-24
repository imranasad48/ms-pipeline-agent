"""The live sweep: every evaluated case through the running workspace, as a person sees it
(`pa evaluation demo sweep [--types a,b]`).

For each failure type of the demo list (demo.py), on the workspace that is running now:

  inject    with the demo tool (the only thing here that touches the data root);
  watch     what a person can watch, and nothing else: the dashboard's pages over HTTP and the alert
            log (the ledger `pa alerts list` prints). No state file, queue or database of the
            workspace is read to decide anything;
  record    seconds from the injection to the finding being visible, and to the final outcome; the
            page; the plain-language text shown; the emails; what the destination table did;
  picture   a headless-Chrome screenshot (1280 px wide) of the page showing the outcome;
  clean up  as a person would, through the dashboard's own forms: every proposal is rejected (never
            approved), a report the sweep filed and the business alerts it caused are closed with a
            note; then the demo tool restores the data root and proves it identical;
  confirm   the case is over: no open data incident, no held load, no waiting proposal; the
            restored files' OWN LOADS HAVE FINISHED (detection evaluated the files as restored, the
            service started the loads that pass called for, each of them succeeded, and every
            pipeline that reads a restored file is on record as loaded from the files it was loaded
            from before the injection); and EVERY destination table of the workspace holds what it
            held before the injection. A table that looks untouched says nothing about a load that
            is still to come: the next case's injection would meet it (`load_to_come`).

A case passes when four things hold, all fixed before any run:
  1. the outcome seen live equals the outcome the demo list expects (the healing evaluation's);
  2. it is visible to a person on the page the demo tool names, with a plain-language text;
  3. the email the alert policy promises for that outcome was sent exactly once, and no email at all
     was sent twice;
  4. after the restore the data root is verified identical and the workspace returns to clean with
     nothing but the cleaning a person is asked for.

The email each outcome promises (alerts/alerter.py):
  a proposal ready for approval      FIX STAGED, once
  escalated by the agent             NEEDS A HUMAN, once
  escalated by policy                PIPELINE BROKE, once, when a finding of the case is critical
                                     (the severities of the evaluated case), else none
  no change needed, informational,
  asks a person                      none (they are in the feed, the waiting list and the daily digest)

A new column is taken one step further: "load it" up to the proposal, which is then rejected. For a
real-world event the report is filed the way a person files one (the incidents page's form), and the
business alerts it raises are recorded with whether anything flagged it as a data error.
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import html as H
import json
import re
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from . import demo
from . import settings as S

REASON = "live sweep"
CHROME = ("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome", "google-chrome", "chromium",
          "chromium-browser")
WIDTH = 1280
MOVING = ("open", "heal_queued", "healing", "applied", "verifying")     # states that are on their way somewhere
LOAD_FAMILY = "run_health"                                              # about a load, not about data
BACKLOG = "found at first evaluation"       # recorded when a source was first looked at: never acted on, not the sweep's
STAGED, HUMAN, BROKE = "FIX STAGED", "NEEDS A HUMAN", "PIPELINE BROKE"
COLUMNS = ("type", "expected outcome", "what happened live", "page", "seconds to visible", "seconds to outcome",
           "email", "restored clean", "first pass", "after fix")


class Stop(Exception):
    """The sweep must not go on (the data root could not be proven restored, or the workspace is
    not clean and cannot be cleaned the way a person would)."""


# ------------------------------------------------------------------ reading a page as a person does
def text(fragment: str) -> str:
    fragment = re.sub(r"<(script|style)\b.*?</\1>", " ", fragment, flags=re.S)
    return " ".join(H.unescape(re.sub(r"<[^>]+>", " ", fragment)).split())


def _tables(page: str) -> list:
    """[(header texts, [[cell html, ...], ...])] for every table of a page."""
    out = []
    for t in re.findall(r"<table\b.*?</table>", page, flags=re.S):
        heads = [text(x) for x in re.findall(r"<th\b[^>]*>(.*?)</th>", t, flags=re.S)]
        rows = [re.findall(r"<td\b[^>]*>(.*?)</td>", r, flags=re.S)
                for r in re.findall(r"<tr\b[^>]*>(.*?)</tr>", t, flags=re.S)]
        out.append((heads, [r for r in rows if r]))
    return out


def _codes(fragment: str) -> list:
    return [text(x) for x in re.findall(r"<code\b[^>]*>(.*?)</code>", fragment, flags=re.S)]


def _kv(fragment: str) -> dict:
    return {text(k): text(v) for k, v in re.findall(r"<dt\b[^>]*>(.*?)</dt>\s*<dd\b[^>]*>(.*?)</dd>", fragment, flags=re.S)}


def _hidden(fragment: str) -> dict:
    return {k: H.unescape(v) for k, v in re.findall(r'<input type="hidden" name="([^"]+)" value="([^"]*)"', fragment)}


def open_incidents(page: str) -> list:
    """The rows of the Incidents page's "Open incidents" table."""
    out = []
    for heads, rows in _tables(page):
        if "what was seen" not in heads or "detected" not in heads:
            continue
        for r in rows:
            d = {h: c for h, c in zip(heads, r)}
            what = d["what was seen"]
            out.append({"period": text(d["period"]), "severity": text(d["severity"]), "state": text(d["state"]),
                        "pipeline": text(d["pipeline"]), "source": text(d["source"]),
                        "what": text(what.split("<br>")[0]), "check": (_codes(what) or [""])[0],
                        "family": text(d["family"]), "id": text(d["id"]), "detected": text(d["detected"])})
    return out


def held_loads(page: str) -> list:
    out = []
    for heads, rows in _tables(page):
        if heads[:5] == ["pipeline", "source", "period", "check", "incident"]:
            out += [{"pipeline": text(r[0]), "source": text(r[1]), "period": text(r[2]), "check": text(r[3]),
                     "incident": text(r[4])} for r in rows]
    return out


def waiting(page: str) -> list:
    """The "Waiting for your decision" card: [{incident, text, actions}]."""
    m = re.search(r'<section class="card decisions">(.*?)</section>', page, flags=re.S)
    out = []
    for item in (m.group(1).split('<div class="decision">')[1:] if m else []):
        forms = re.findall(r'<form method="post" action="/incident-action">(.*?)</form>', item, flags=re.S)
        hidden = [_hidden(f) for f in forms]
        if not hidden:
            continue
        out.append({"incident": hidden[0].get("incident_id", ""), "actions": sorted({h.get("action", "") for h in hidden}),
                    "text": text(item.split('<div class="actions">')[0])})
    return out


def ready_cards(page: str) -> list:
    """The Overview's "Awaiting your approval" cards."""
    out = []
    for card in page.split('<section class="card ready">')[1:]:
        card = card.split("</section>")[0]
        head = re.search(r"<h2>(.*?)</h2>", card, flags=re.S)
        sub = re.search(r'<p class="sub">(.*?)</p>', card, flags=re.S)
        sub_t = text(sub.group(1)) if sub else ""
        diag = re.search(r"<h3>Diagnosis</h3>(.*?)<h3>", card, flags=re.S)
        out.append({"proposal": (_codes(head.group(1)) or [""])[0] if head else "",
                    "incidents": [c for c in _codes(sub.group(1) if sub else "") if c.startswith("inc_")],
                    "decision": sub_t.rsplit("agent decision:", 1)[-1].strip() if "agent decision:" in sub_t else "",
                    "sub": sub_t, "diagnosis": text(diag.group(1)) if diag else ""})
    return out


def feed_entries(page: str) -> list:
    """The entries of the "Handled automatically" page."""
    out = []
    for item in page.split('<div class="decision entry">')[1:]:
        item = item.split('<div class="decision entry">')[0]
        what = re.search(r'<div class="what">(.*?)</div>', item, flags=re.S)
        if not what:
            continue
        w = what.group(1)
        spans = re.findall(r"<span\b[^>]*>(.*?)</span>", w, flags=re.S)
        tags = [text(x) for x in re.findall(r'<span class="tag[^"]*">(.*?)</span>', w, flags=re.S)]
        where = next((text(x) for x in spans if "&middot;" in x or "/pipeline/" in x), "")
        parts = [p.strip() for p in where.split("·")]
        kv = _kv(item)
        inc = re.search(r'href="/incident/([^"]+)"', item)
        when = re.search(r'<span class="muted nowrap">(.*?)</span>', w, flags=re.S)
        out.append({"title": text((re.search(r"<b>(.*?)</b>", w, flags=re.S) or [None, ""])[1]),
                    "kind": tags[0] if tags else "", "pipeline": parts[0] if parts else "",
                    "source": parts[1] if len(parts) > 1 else "", "period": parts[2] if len(parts) > 2 else "",
                    "at": text(when.group(1)) if when else "", "seen": kv.get("What was seen", ""),
                    "why": kv.get("Why nothing more was done", ""), "effect": kv.get("What it means for the data", ""),
                    "incident": inc.group(1) if inc else "", "key": _hidden(item).get("key", ""),
                    "can_treat": "/feed/treat" in item})
    return out


def _entry(x: dict):
    """What tells one feed entry from another: its own key (the incident and which time it happened)."""
    return x["key"] or (x["incident"], x["kind"], x["at"])


def business_page(page: str) -> dict:
    """{"rules": {rule id: {"name", "open"}}, "alerts": [{alert_id, rule, where, message}], "pages": n}."""
    rules = {}
    for heads, rows in _tables(page):
        if heads[:3] == ["rule", "when it happens", "alerts"]:
            for r in rows:
                rid = re.search(r'href="/business\?rule=([^"&]+)"', r[2])
                n = re.search(r"([\d,]+) open", text(r[2]))
                if rid:
                    rules[H.unescape(rid.group(1))] = {"name": text((re.search(r"<b>(.*?)</b>", r[0], flags=re.S) or [None, r[0]])[1]),
                                                       "open": int(n.group(1).replace(",", "")) if n else 0,
                                                       "treatment": text(r[1])}
    alerts = []
    for item in page.split('<div class="decision entry">')[1:]:
        what = re.search(r'<div class="what">(.*?)</div>', item, flags=re.S)
        msg = re.search(r"</div>\s*<p>(.*?)</p>", item, flags=re.S)
        alerts.append({"alert_id": _hidden(item).get("alert_id", ""),
                       "rule": text((re.search(r"<b>(.*?)</b>", what.group(1), flags=re.S) or [None, ""])[1]) if what else "",
                       "where": text(what.group(1)) if what else "", "message": text(msg.group(1)) if msg else ""})
    pages = re.search(r"page \d+ of (\d+)", text(page))
    return {"rules": rules, "alerts": alerts, "pages": int(pages.group(1)) if pages else 1}


def pipeline_page(page: str) -> dict:
    """What the pipeline's page says about its table and its latest run."""
    kv = _kv(page)
    run = kv.get("run", "")
    rows = re.sub(r"[^\d]", "", kv.get("rows", ""))
    return {"last_load": kv.get("last load", ""), "rows": int(rows) if rows else None,
            "run_id": run.split(" ")[0] if run else "", "run_status": (run.split(" ") + ["", ""])[1],
            "run_phase": kv.get("phase", ""), "rows_written": kv.get("rows written", ""),
            "rows_set_aside": kv.get("rows set aside", ""), "run_error": kv.get("error", ""),
            "held": bool(held_loads(page))}


def incident_page(page: str) -> dict:
    kv = _kv(page)
    return {"seen": kv.get("What was seen", ""), "stands": kv.get("Where it stands", ""), "latest": kv.get("Latest", ""),
            "why": kv.get("Why nothing more was done", "")}


# ------------------------------------------------------------------ the dashboard, over HTTP
class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


class Dash:
    """The dashboard over HTTP. The older technical pages are read at /classic/<address>: their
    markup is what the parsers above read; the pages a person uses now are dashboard/ui."""
    def __init__(self, base: str, timeout: float = 60):
        self.base, self.timeout = base.rstrip("/"), timeout
        self._post = urllib.request.build_opener(_NoRedirect)

    def get(self, path: str) -> str:
        last = None
        for _ in range(5):                                # a page is rebuilt per request: one may be slow
            try:
                with urllib.request.urlopen(self.base + path, timeout=self.timeout) as r:
                    return r.read().decode("utf-8", errors="replace")
            except (urllib.error.URLError, TimeoutError, ConnectionError) as ex:
                last = ex
                time.sleep(2)
        raise Stop(f"the dashboard does not answer at {self.base}{path}: {last}")

    def post(self, path: str, **form) -> tuple[bool, str]:
        """Send one of the dashboard's forms. (accepted, the message the person is shown)."""
        req = urllib.request.Request(self.base + path, method="POST", data=urllib.parse.urlencode(form).encode(),
                                     headers={"Origin": self.base, "Content-Type": "application/x-www-form-urlencoded"})
        try:
            with self._post.open(req, timeout=self.timeout) as r:
                return True, text(r.read().decode("utf-8", errors="replace"))[:300]
        except urllib.error.HTTPError as ex:
            if ex.code != 303:
                return False, f"HTTP {ex.code}: {ex.read().decode('utf-8', errors='replace')[:300]}"
            from ..dashboard.flash import cookie_of
            ask = urllib.request.Request(self.base + "/said", headers={"Cookie": cookie_of(ex.headers)})
            with urllib.request.urlopen(ask, timeout=self.timeout) as r:
                said = json.loads(r.read().decode())
            return not said["err"], said["msg"]

    def query(self, sql: str) -> list:
        """The Health area's read-only query box, answered as CSV."""
        req = urllib.request.Request(self.base + "/health/query", method="POST",
                                     data=urllib.parse.urlencode({"sql": sql, "output": "csv"}).encode(),
                                     headers={"Origin": self.base, "X-Asked-By": "system"})   # logged as the system's
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return list(csv.reader(r.read().decode("utf-8").splitlines()))
        except (urllib.error.URLError, TimeoutError) as ex:
            return [["error"], [str(ex)]]

    # -- what the pages say
    def incidents(self) -> tuple[list, list, list]:
        page = self.get("/classic/incidents")
        return open_incidents(page), held_loads(page), waiting(page)

    def feed(self) -> list:
        return feed_entries(self.get("/classic/handled?show=all"))

    def ready(self) -> list:
        """What waits for approval, as a person sees it on Home ("/", under "What needs you"). Home
        names no identifiers, so those are read from the engineers' Overview; a proposal counts
        only when Home lists it too."""
        home = self.get("/")
        return [c for c in ready_cards(self.get("/classic/overview")) if f'data-need="proposal:{c["proposal"]}"' in home]

    def business(self) -> dict:
        """{"open": {rule id: n}, "names": {rule id: name}, "alerts": {alert id: {...}}}, every page of every rule."""
        first = business_page(self.get("/classic/business?show=open"))
        out = {"open": {k: v["open"] for k, v in first["rules"].items()},
               "names": {k: v["name"] for k, v in first["rules"].items()},
               "treatment": {k: v["treatment"] for k, v in first["rules"].items()}, "alerts": {}}
        for rid, n in out["open"].items():
            if not n:
                continue
            pg, pages = 1, 1
            while pg <= pages:
                b = business_page(self.get(f"/classic/business?show=open&rule={urllib.parse.quote(rid)}&page={pg}"))
                pages = b["pages"]
                for a in b["alerts"]:
                    if a["alert_id"]:
                        out["alerts"][a["alert_id"]] = {**a, "rule_id": rid}
                pg += 1
        return out

    def pipeline(self, pid: str) -> dict:
        return pipeline_page(self.get(f"/pipeline/{urllib.parse.quote(pid)}"))

    def incident(self, iid: str) -> dict:
        return incident_page(self.get(f"/incident/{urllib.parse.quote(iid)}"))

    def check_of(self, iid: str) -> str:
        """The check that raised a finding, as its technical page names it ("" when it names none)."""
        page = self.get(f"/incident/{urllib.parse.quote(iid)}") if iid else ""
        return next((c for c in _codes(page) if re.fullmatch(r"[a-z_]+\.[a-z_]+(?::.*)?", c)), "")


# ------------------------------------------------------------------ expectations, fixed before any run
def expectation(label: str) -> dict:
    """What an outcome label of the demo list means for what is watched."""
    label = " ".join(str(label).split())
    held = label.endswith("load held")
    if label.startswith("own case"):                    # no evaluated outcome: seen, told as promised, and clean again
        kind = "OWN"
    elif label.startswith("asks a person"):
        kind = "ASK"
    elif "ready for approval" in label:
        kind = "READY"
    elif label.startswith("informational"):
        kind = "INFO"
    elif label.startswith("no change needed"):
        kind = "NO_CHANGE"
    elif label.startswith("escalated by policy"):
        kind = "POLICY"
    elif label.startswith("escalated by the agent"):
        kind = "AGENT"
    else:
        kind = "OTHER"
    return {"label": label, "kind": kind, "held": held,
            "agent": kind in ("READY", "AGENT") or (kind == "OWN" and "work out a fix" in label) or (kind == "NO_CHANGE" and "(agent)" in label)}


def expected_email(exp: dict, severities: list) -> str | None:
    """The alert the policy promises for an outcome (alerts/alerter.py); None: no email."""
    if exp["kind"] == "READY":
        return STAGED
    if exp["kind"] == "AGENT":
        return HUMAN
    if exp["kind"] == "POLICY":
        return BROKE if "critical" in severities else None
    return None


READY_LABEL = {"FIX": "FIX", "CONTAIN": "CONTAIN", "CONTAIN_PENDING": "CONTAIN pending confirmation"}


# ------------------------------------------------------------------ the sweep
def content_of(fetched, load_time_column=None):
    """One digest of a table's rows whatever their order, without the load-time column."""
    if fetched is None:
        return None
    cols, rows = fetched
    keep = [i for i, c in enumerate(cols) if c != load_time_column]
    h = hashlib.sha256()
    for line in sorted(json.dumps([r[i] for i in keep], ensure_ascii=False, default=str) for r in rows):
        h.update(line.encode())
        h.update(b"\n")
    return h.hexdigest()


class Sweep:
    def __init__(self, ws, out: Path, log=print, poll_s: float = 2.0, visible_timeout_s: float = 900,
                 outcome_timeout_s: float = 600, agent_timeout_s: float = 4200, clean_timeout_s: float = 1200,
                 email_wait_s: float = 100, max_agent_runs: int | None = None, base_url: str | None = None,
                 screenshots: bool = True, quiet_email_wait_s: float = 45, run_wait_s: float = 180,
                 reason: str | None = None, content_every_s: float = 15.0):
        from ..alerts.ledger import Ledger
        self.ws, self.out, self.log = ws, Path(out), log
        self.content_every_s = content_every_s      # the table is read from the warehouse this often at most
        self.poll_s, self.visible_timeout_s, self.outcome_timeout_s = poll_s, visible_timeout_s, outcome_timeout_s
        self.agent_timeout_s, self.clean_timeout_s, self.email_wait_s = agent_timeout_s, clean_timeout_s, email_wait_s
        self.max_agent_runs = max_agent_runs
        self.reason = reason or REASON                    # the reason given with every rejection and closing
        self.screenshots, self.quiet_email_wait_s, self.run_wait_s = screenshots, quiet_email_wait_s, run_wait_s
        self.dash = Dash(base_url or f"http://127.0.0.1:{ws.dashboard_port}")
        self.ledger = Ledger(ws.alerts_db)                # the alert log `pa alerts list` prints
        got = demo.evaluated(ws)
        self.own = got is None                            # the workspace's own cases (faults.py): no evaluated outcome
        self.cases, self.rows, self.results_dir = got or demo.own_cases(ws)
        (self.out / "screenshots").mkdir(parents=True, exist_ok=True)

    # -- the alert log
    def emails(self, known: set) -> list:
        return [{"key": r["key"], "trigger": r["trigger"], "subject": r["subject"] or "", "sent_at": r["sent_at"],
                 "backend": r["backend"], "outcome": r["outcome"], "group": r["group_id"] or ""}
                for r in self.ledger.rows() if r["key"] not in known]

    def about(self, e: dict, source: str, period: str = "") -> bool:
        """Is this email about a finding of this source (and period)? Its subject is a plain sentence with
        no internal name, so what it is about is what its findings are about."""
        import sqlite3
        con = sqlite3.connect(f"file:{self.ws.incidents_db}?mode=ro", uri=True, timeout=10)
        try:
            of = con.execute("SELECT source_id, period FROM incidents WHERE group_id=?", (e["group"],)).fetchall()
        finally:
            con.close()
        return any(s == source and (not period or p == period) for s, p in of)

    def email_keys(self) -> set:
        return {r["key"] for r in self.ledger.rows(include_seeded=True)}

    # -- the case
    def target(self, t: str) -> dict:
        c, row = self.cases[t], self.rows.get(t, {})
        pid = demo._pipeline(row) or (c.get("synthetic") or {}).get("pipeline_id", "")
        sev = []
        plan = self.results_dir / "cases" / t / "plan.json" if self.results_dir else None      # the evaluated case's own findings
        if plan and plan.is_file():
            doc = json.loads(plan.read_text())
            ids = set(doc.get("incident_ids") or [])
            sev = sorted({i["severity"] for i in doc.get("all_incidents") or [] if i["incident_id"] in ids})
        return {"type": t, "source": c["source_id"], "period": demo._period(c, row), "pipeline": pid,
                "synthetic": c.get("synthetic") if c.get("mode") == "synthetic" else None,
                "expected": expectation(row.get("outcome", "")), "severities": sev,
                "business_expected": str(row.get("business_alerts") or "").strip()}

    def baseline(self, tg: dict) -> dict:
        """The workspace as it is before a case's injection: what the case is measured against, and
        what it must leave behind."""
        rows, _, _ = self.dash.incidents()
        return {"open_ids": {r["id"] for r in rows}, "pipeline": self.dash.pipeline(tg["pipeline"]),
                "feed": {_entry(x) for x in self.dash.feed()},
                "emails": self.email_keys(), "rows": self.table_rows(tg["pipeline"]),
                "content": self.content(tg["pipeline"]),
                "business": self.dash.business() if tg["synthetic"] else None,
                "live": self.live_state(), "warehouse": self.warehouse_findings(),
                **self.before_injection()}

    def clean_state(self) -> dict:
        """What must be empty between cases, as the pages show it."""
        rows, held, wait = self.dash.incidents()
        data = [r for r in rows if r["family"] != LOAD_FAMILY and BACKLOG not in r["state"]]
        broken = [r for r in rows if r["family"] == LOAD_FAMILY and r["severity"] == "critical"]
        ready = self.dash.ready()
        return {"data_incidents": data, "failed_loads": broken, "held": held, "ready": ready,
                "waiting": [w for w in wait if any(r["id"] == w["incident"] for r in data)],
                "clean": not (data or broken or held or ready)}

    def observe(self, tg: dict, base: dict) -> dict:
        """One look at the pages. {"visible": page or None, "final": label or None, ...}."""
        rows, held, wait = self.dash.incidents()
        rows = [r for r in rows if BACKLOG not in r["state"]]
        if tg["synthetic"]:
            mine = [r for r in rows if r["source"] == tg["source"] and r["period"] == tg["period"]
                    and r["pipeline"] == tg["pipeline"] and r["family"] == "person"]
        else:
            mine = [r for r in rows if r["source"] == tg["source"] and r["period"] == tg["period"]
                    and r["pipeline"] == tg["pipeline"] and r["family"] != "person"]
        other = [r for r in rows if r not in mine and r["id"] not in base["open_ids"]]
        feed = [x for x in self.dash.feed() if x["source"] == tg["source"] and x["period"] == tg["period"]
                and x["pipeline"] == tg["pipeline"] and _entry(x) not in base["feed"]]
        quiet = {x["incident"] for x in feed}
        loud = [r for r in mine if r["id"] not in quiet]
        hold = [h for h in held if h["pipeline"] == tg["pipeline"] and h["source"] == tg["source"]
                and h["period"] == tg["period"]]
        out = {"rows": mine, "other": other, "feed": feed, "held": hold, "visible": None, "final": None, "page": "",
               "text": "", "ids": [r["id"] for r in mine]}
        if mine:
            out["visible"] = "/incidents"
        elif feed:
            out["visible"] = "/handled"
        if not mine and not feed:
            return out
        ids = {r["id"] for r in mine}
        if tg["synthetic"]:
            wait = []           # a report is its reporter's to close from the first moment: that is not its outcome
        if loud and any(r["state"] in MOVING and not any(w["incident"] == r["id"] for w in wait) for r in loud):
            return out                                    # still on its way
        cards = [c for c in self.dash.ready() if set(c["incidents"]) & ids] if ids else []
        asks = [w for w in wait if w["incident"] in {r["id"] for r in loud}]
        if cards:
            c = cards[0]
            out.update(final=f"{READY_LABEL.get(c['decision'], c['decision'])} ready for approval", page="/",
                       text=f"Awaiting your approval: {c['sub']}. {c['diagnosis'][:500]}", proposal=c["proposal"])
        elif loud and any(r["state"].startswith("proposal_ready") for r in loud):
            return out                                    # the card is not on the Overview yet
        elif asks and all(r["id"] in {w["incident"] for w in asks} for r in loud):
            a = asks[0]
            new_col = {"load_column", "ignore_column"} <= set(a["actions"])
            out.update(final="asks a person: load it or ignore it" if new_col else
                       "waits for a person (the policy says to ask first)", page="/incidents",
                       text="Waiting for your decision: " + a["text"], ask=a)
        elif loud:
            pages = {r["id"]: self.dash.incident(r["id"]) for r in loud}
            latest = " | ".join(p["latest"] for p in pages.values())
            failed = [r for r in loud if r["state"].startswith("heal_failed")]
            by_agent = ("the healing agent escalated" in latest or "the agent recommends no change" in latest)
            if failed:
                label = "no approvable outcome (the heal failed)"
            elif by_agent:
                label = "escalated by the agent"
            else:
                label = "escalated by policy (no agent)"
            first = loud[0]
            out.update(final=label + (", load held" if hold else ""), page="/incidents",
                       text=f"{first['what']}: {pages[first['id']]['seen']} Where it stands: "
                            f"{pages[first['id']]['stands']}. Latest: {pages[first['id']]['latest']}"
                            + (" Held loads: " + ", ".join(h["pipeline"] for h in hold) if hold else ""),
                       latest=latest)
        else:                                             # everything of the case is in the feed
            kinds = {x["kind"] for x in feed}
            x = feed[0]
            if kinds == {"checked, nothing to change"}:
                agent = any(e["why"].startswith("The system examined it") for e in feed)
                label = "no change needed (" + ("agent" if agent else "triage, no agent") + ")"
            elif kinds == {"recorded only"}:
                label = "informational finding: no action"
            else:
                label = "handled automatically (" + ", ".join(sorted(kinds)) + ")"
            out.update(final=label, page="/handled",
                       text=f"{x['title']} ({x['kind']}). What was seen: {x['seen']} Why nothing more was done: "
                            f"{x['why']} What it means for the data: {x['effect']}")
        return out

    # -- the two areas: what a case tried is in the test area, live changes only by normal loads
    def note_scopes(self) -> None:
        from ..runtime.storage import workspace as SWS
        try:
            self._scopes = getattr(self, "_scopes", set()) | set(SWS.scopes(self.ws))
        except OSError:
            pass

    def live_state(self) -> dict:
        """Every destination table of the live area as it is now: its identity in the warehouse,
        the identity its last recorded load left, and which run that was."""
        from ..runtime.storage import keep as KP
        st = self.ws.storage
        if not st.exists():
            return {}

        def q(con):
            have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if not {"_pa_load_state", "_pa_runs"} <= have:
                return {}
            return {r[0]: {"check": r[1], "last_run": r[2], "origin": r[3]} for r in con.execute(
                "SELECT s.table_name, s.table_check, s.last_run_id, r.origin FROM _pa_load_state s LEFT JOIN _pa_runs r "
                "ON r.pipeline_id = s.pipeline_id AND r.run_id = s.last_run_id")}
        rec = st.read(q)
        return {t: {"identity": st.identity(t), **(rec.get(t) or {"check": None, "last_run": None, "origin": None})}
                for t in sorted(KP.destinations(self.ws.contracts))}

    def warehouse_findings(self) -> set:
        """Every occurrence of a warehouse finding ever raised: {(incident id, occurrence)}."""
        from ..state import read_only
        return {(r["incident_id"], r["occurrence"]) for r in read_only(
            self.ws.incidents_db, "SELECT incident_id, occurrence FROM incidents WHERE check_family='warehouse'")}

    def warehouse_checks(self, base: dict, rec: dict) -> dict:
        """After the case: the warehouse checks read back in full every table the case loaded and the
        case's own, through the running service, and every warehouse finding the case raised."""
        from .. import internal_api as IA
        from ..runtime.storage import keep as KP
        from ..state import read_only
        dests = KP.destinations(self.ws.contracts)
        tables = sorted({x.split(" ", 1)[0] for x in ((rec.get("areas") or {}).get("live_changed") or [])}
                        | {t for t, p in dests.items() if p == rec.get("pipeline")})
        client = IA.Client.for_workspace(self.ws, timeout=900)
        name = self.ws.storage.record_file.name
        for t in tables:
            client.post("/internal/warehouse/look", {"file": name, "table": t, "full": True})
        new = self.warehouse_findings() - base.get("warehouse", set())
        rows = {r["incident_id"]: r for r in read_only(
            self.ws.incidents_db, "SELECT incident_id, check_id, source_id, observed_json FROM incidents "
                                  "WHERE check_family='warehouse'")}
        return {"looked": tables, "raised": [f"{rows[i]['source_id']}: {rows[i]['check_id']} (occurrence {o})"
                                             for i, o in sorted(new)]}

    def areas(self, base: dict) -> dict:
        from ..runtime.storage import workspace as SWS
        was = base.get("live") or {}

        def look():
            changed, unexplained = [], []
            for t, s in self.live_state().items():
                if s["identity"] == (was.get(t) or {}).get("identity"):
                    continue
                changed.append(f"{t} (run {s['last_run']})")
                if s["identity"] != s["check"] or s["origin"] != "airflow" or s["last_run"] == (was.get(t) or {}).get("last_run"):
                    unexplained.append(f"{t}: now {s['identity']}, its last recorded load ({s['last_run']}, {s['origin']}) "
                                       f"left {s['check']}")
            return changed, unexplained
        # A load writes the table and then its record (one after the other where the storage cannot do
        # both at once), and one changed file is loaded by every pipeline that reads it: a look between
        # the two sees a table no recorded load explains. Such a load records itself within moments; a
        # change made any other way stays unexplained however long one waits.
        end = time.time() + self.run_wait_s
        changed, unexplained = look()
        while unexplained and time.time() < end:
            time.sleep(max(self.poll_s, 1.0))
            changed, unexplained = look()
        return {"storage": self.ws.storage.facts()["label"], "tries": sorted(getattr(self, "_scopes", set())),
                "live_changed": changed, "live_changed_outside_a_normal_load": unexplained,
                "left_in_test_area": SWS.scopes(self.ws)}

    def wait_for(self, fn, timeout: float, what: str):
        end = time.time() + timeout
        while True:
            self.note_scopes()
            got = fn()
            if got:
                return got
            if time.time() >= end:
                self.log(f"    timed out after {timeout:.0f} s waiting for {what}")
                return None
            time.sleep(self.poll_s)

    def screenshot(self, path: str, name: str, height: int = 1800) -> str:
        exe = next((c for c in CHROME if Path(c).is_file() or shutil.which(c)), None)
        dest = self.out / "screenshots" / f"{name}.png"
        if exe is None or not self.screenshots:
            return ""
        prof = tempfile.mkdtemp(prefix="pa-sweep-chrome-")
        try:
            subprocess.run([exe, "--headless=new", "--disable-gpu", "--hide-scrollbars", "--no-first-run",
                            f"--user-data-dir={prof}", f"--window-size={WIDTH},{height}", "--virtual-time-budget=4000",
                            f"--screenshot={dest}", self.dash.base + path], capture_output=True, timeout=120)
        except (OSError, subprocess.SubprocessError) as ex:
            self.log(f"    screenshot failed: {ex}")
        finally:
            shutil.rmtree(prof, ignore_errors=True)
        return str(dest) if dest.is_file() else ""

    def load_state(self, tg: dict, base: dict, wait_run: bool) -> dict:
        """What the destination table did, from the pipeline's page (and the query box for the rows)."""
        pid = tg["pipeline"]

        def settled():
            p = self.dash.pipeline(pid)
            return p if (p["held"] or (p["run_id"] != base["pipeline"]["run_id"] and p["run_status"] != "running")) else None
        p = (self.wait_for(settled, self.run_wait_s, f"a new run of {pid}") if wait_run else None) or self.dash.pipeline(pid)
        rows = self.table_rows(pid)
        was = base["rows"]
        if p["held"]:
            what = "held" + (": table unchanged" if rows == was else f": rows {was} -> {rows}")
        elif p["run_id"] == base["pipeline"]["run_id"]:
            what = "no new run yet: table unchanged" if rows == was else f"rows {was} -> {rows}"
        elif p["run_status"] == "succeeded":
            what = (f"loaded: {rows} rows, as before" if rows == was else f"loaded: rows {was} -> {rows}") + (
                f" ({p['rows_set_aside']} set aside)" if p["rows_set_aside"] and not p["rows_set_aside"].startswith("0 ") else "")
        else:
            what = f"load {p['run_status'] or 'not finished'}: " + ("table unchanged" if rows == was else f"rows {was} -> {rows}")
        return {"state": what, "held": p["held"], "rows_before": was, "rows": rows, "run_id": p["run_id"],
                "run_status": p["run_status"], "error": p["run_error"][:300]}

    # -- when a case is over: the restored files' own loads have finished and every table is what it was
    def file_ledger(self) -> dict:
        """{data-root-relative file: (size, modification time, content digest)} as detection last saw it."""
        from ..state import read_only
        return {r["rel"]: (r["size"], r["mtime_ns"], r["sha"])
                for r in read_only(self.ws.incidents_db, "SELECT rel, size, mtime_ns, sha FROM files")}

    def loaded_from(self, pids) -> dict:
        """{pipeline: {(source, file): digest}} each table is on record as loaded from."""
        from ..runtime import incremental as INC
        return {pid: INC.loaded_digests(self.ws.warehouse, pid) for pid in pids}

    def table_digests(self, was: dict | None = None) -> dict:
        """{destination table: {"written", "content"}} of the live area, read from the warehouse.
        Where the storage itself says when a table was last written (a warehouse does; a local
        file does not), a table not written since ``was`` is not read again: its content is taken
        from there. Anywhere else every table is read every time."""
        from ..contracts import shared as SH
        out = {}
        for path in sorted(self.ws.contracts.glob("*.yaml")):
            d = (SH.load(path) or {}).get("destination") or {}
            t = d.get("table")
            if not t:
                continue
            info = self.ws.storage.info(t)
            written = [info["rows"], info["modified"]] if info and info.get("modified") is not None else None
            if written is not None and was and (was.get(t) or {}).get("written") == written:
                out[t] = was[t]
            else:
                out[t] = {"written": written,
                          "content": content_of(self.ws.storage.fetch(t), d.get("load_time_column")) if info else None}
        return out

    def before_injection(self) -> dict:
        from ..lifecycle import source_pipelines
        pids = sorted({p for ps in source_pipelines(self.ws.contracts).values() for p in ps})
        self._tables = self.table_digests(getattr(self, "_tables", None))
        return {"ledger": self.file_ledger(), "loaded_from": self.loaded_from(pids), "tables": dict(self._tables)}

    def restoring(self) -> dict:
        """What is about to be restored: the files, and the pipelines that read them."""
        from ..contracts import periods as P
        from ..contracts import shared as SH
        files = [r["file"] for r in (demo._active(self.ws) or {}).get("files") or []]
        reads: dict = {}
        for path in sorted(self.ws.contracts.glob("*.yaml")):
            raw = SH.load(path) or {}
            for s in raw.get("sources") or []:
                try:
                    rx = P.compile_pattern(s["path_pattern"])
                except (KeyError, TypeError, ValueError):
                    continue
                for rel in files:
                    if rx.fullmatch(rel) or P.relative(s["path_pattern"]) == rel:
                        reads.setdefault(str(raw.get("pipeline_id") or path.stem), set()).add((str(s["id"]), rel))
        return {"files": files, "pipelines": {p: sorted(v) for p, v in reads.items()}, "at": time.time()}

    def loads_since(self, restored: dict) -> list:
        """The loads the service started, since the restore, for a pipeline that reads a restored file."""
        try:
            doc = json.loads((self.ws.state / "internal" / "loads.json").read_text())
        except (OSError, ValueError):
            return []
        since = dt.datetime.fromtimestamp(restored["at"]).isoformat(timespec="milliseconds")
        return [f"{r['pipeline_id']}: {r['run_id']}" for r in doc.get("loads") or []
                if r.get("run_id") and r.get("pipeline_id") in restored["pipelines"]
                and str(r.get("pass_reported_at") or "") >= since]

    def run_status(self, pid: str, run_id: str) -> str | None:
        def q(con):
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_runs'").fetchone():
                return None
            r = con.execute("SELECT status FROM _pa_runs WHERE pipeline_id=? AND run_id=?", (pid, run_id)).fetchone()
            return r[0] if r else None
        st = self.ws.storage
        return st.read(q) if st.exists() else None

    def load_to_come(self, base: dict, restored: dict) -> str | None:
        """Why the restored files' own loads are not over (None: they are). In the order things
        happen after a restore: detection evaluates the restored files; the service starts the
        loads that pass calls for; each load finishes; and every pipeline that reads a restored
        file is on record as loaded from the very files it was loaded from before the injection."""
        from ..internal_api import Client
        now, was = self.file_ledger(), base.get("ledger") or {}
        for rel in restored["files"]:
            p = Path(self.ws.data_root) / rel
            if not p.is_file():
                if rel in now:
                    return f"detection has not seen yet that {rel} is gone again"
                continue
            st = p.stat()
            if rel not in now or now[rel][:2] != (st.st_size, st.st_mtime_ns) or (rel in was and now[rel] != was[rel]):
                return f"detection has not evaluated the restored file {rel} yet"
        deciding = Client.for_workspace(self.ws, timeout=30).get("/internal/status").get("arrivals_deciding")
        if deciding is None:
            return ("the running service does not say whether it is starting loads (it runs an older version: "
                    "restart it)")
        if deciding:
            return "the service is starting the loads of the pass that saw the restored files"
        for line in self.loads_since(restored):
            pid, run_id = line.split(": ", 1)
            status = self.run_status(pid, run_id)
            if status != "succeeded":
                return (f"the load of the restored file(s) into {pid} (run {run_id}) "
                        + ("failed" if status == "failed" else "has not finished"))
        loaded = self.loaded_from(restored["pipelines"])
        for pid, reads in restored["pipelines"].items():
            if self.dash.pipeline(pid)["run_status"] in ("running", "queued"):
                return f"a load of {pid} is running"
            before = (base.get("loaded_from") or {}).get(pid) or {}
            for key in reads:
                if (loaded.get(pid) or {}).get(tuple(key)) != before.get(tuple(key)):
                    return (f"{pid}'s table is not on record as loaded from {key[1]} as it was before the injection "
                            "(the restored file is still to be loaded)")
        return None

    def tables_changed(self, base: dict) -> list:
        """The destination tables whose content is not what it was before the injection."""
        self._tables = self.table_digests(getattr(self, "_tables", None) or base.get("tables"))
        return sorted(t for t, v in (base.get("tables") or {}).items()
                      if (self._tables.get(t) or {}).get("content") != v["content"])

    def content(self, pid: str):
        """What the pipeline's live table holds, read from the warehouse itself (not from a page or
        a copy): one digest of its rows in any order, the load time left out. None without a table."""
        from ..contracts import shared as SH
        for path in sorted(self.ws.contracts.glob("*.yaml")):
            raw = SH.load(path) or {}
            d = raw.get("destination") or {}
            if raw.get("pipeline_id") == pid and d.get("table"):
                return content_of(self.ws.storage.fetch(d["table"]), d.get("load_time_column"))
        return None

    def table_rows(self, pid: str):
        dest = self.dest.get(pid)
        if not dest:
            return self.dash.pipeline(pid)["rows"]
        got = self.dash.query(f'SELECT COUNT(*) AS n FROM "{dest}"')
        try:
            return int(got[1][0])
        except (IndexError, ValueError):
            return None

    @property
    def dest(self) -> dict:
        if not hasattr(self, "_dest"):
            self._dest = {}
            for heads, rows in _tables(self.dash.get("/classic/pipelines")):
                if "destination" in heads:
                    for r in rows:
                        self._dest[text(r[heads.index("pipeline")])] = text(r[heads.index("destination")])
        return self._dest

    # -- one case
    def run_case(self, t: str, attempt: int) -> dict:
        tg = self.target(t)
        exp = tg["expected"]
        name = t if attempt == 1 else f"{t}_attempt{attempt}"
        rec = {"type": t, "attempt": attempt, "expected": exp["label"], "source": tg["source"], "period": tg["period"],
               "pipeline": tg["pipeline"], "started_at": dt.datetime.now().isoformat(timespec="seconds"),
               "observed": None, "page": "", "text": "", "visible_s": None, "outcome_s": None, "emails": [],
               "why_failed": [], "notes": []}
        self.log(f"[sweep] {t} (attempt {attempt}): expecting “{exp['label']}” on {tg['pipeline']} <- {tg['source']}, {tg['period']}")
        before = self.clean_state()
        if not before["clean"] or demo._active(self.ws):
            raise Stop(f"the workspace is not clean before {t}: " + json.dumps(
                {k: v for k, v in before.items() if k != "clean" and v}, default=str)[:800])
        base = self.baseline(tg)
        self._scopes = set()
        injected = False
        try:
            t0 = time.time()
            said = demo.inject(t)
            injected = True
            t1 = time.time()                                  # the files are in place: the clocks start here
            rec.update(injected_at=dt.datetime.fromtimestamp(t1).isoformat(timespec="seconds"),
                       inject_seconds=round(t1 - t0, 1), files=said.splitlines()[0])
            self.log("    " + said.splitlines()[0])
            if tg["synthetic"]:
                self._real_world_event(tg, base, rec, t1)
            seen = self.wait_for(lambda: (lambda o: o if o["visible"] else None)(self.observe(tg, base)),
                                 self.visible_timeout_s, "the finding to be visible")
            if seen:
                if rec.get("visible_s") is None:              # (a real-world event was first visible on the Business page)
                    rec.update(visible_s=round(time.time() - t1, 1), visible_page=seen["visible"])
                self.log(f"    visible on {rec['visible_page']} after {rec['visible_s']} s")
                limit = self.agent_timeout_s if exp["agent"] else self.outcome_timeout_s
                done = self.wait_for(lambda: (lambda o: o if o["final"] else None)(self.observe(tg, base)),
                                     limit, "the final outcome")
                last = done or self.observe(tg, base)
                rec.update(outcome_s=round(time.time() - t1, 1) if done else None,
                           observed=last["final"] or "no final outcome: " + ", ".join(
                               f"{r['what']} is {r['state']}" for r in last["rows"]),
                           page=last["page"], text=last["text"], incident_ids=last["ids"],
                           also_raised=[f"{r['pipeline']} / {r['source']} {r['period']}: {r['what']} ({r['state']})"
                                        for r in last["other"]])
                self.log(f"    outcome after {rec['outcome_s']} s: {rec['observed']}")
                rec["load"] = self.load_state(tg, base, wait_run=not last["held"])
                self.log(f"    load: {rec['load']['state']}")
                shot = {"/": "/", "/incidents": "/incidents", "/handled": "/handled?show=all"}.get(last["page"], "/incidents")
                rec["screenshot"] = self.screenshot(shot, name)
                rec["checks"] = sorted({str(r.get("check") or "") for r in last["rows"]} | {self.dash.check_of(x["incident"]) for x in last["feed"]} - {""})
                if exp["kind"] == "OWN":                      # the email its own outcome promises
                    self._emails(tg, exp, base, rec, expected_email(expectation(rec["observed"]), sorted({r["severity"] for r in last["rows"]})))
                else:
                    self._emails(tg, exp, base, rec, expected_email(exp, tg["severities"]))
                if last.get("ask") and {"load_column", "ignore_column"} <= set(last["ask"]["actions"]):
                    self._load_it(tg, base, rec, last["ask"]["incident"], name)
            else:
                rec["observed"] = "nothing became visible"
        finally:
            if injected or demo._active(self.ws):
                self.note_scopes()
                self._clean_up(tg, base, rec)
        try:
            rec["areas"] = self.areas(base)
            a = rec["areas"]
            self.log(f"    areas ({a['storage']}): {len(a['tries'])} try/tries in the test area; live changed: "
                     f"{', '.join(a['live_changed']) or 'nothing'}; outside a normal load: "
                     f"{len(a['live_changed_outside_a_normal_load'])}; left in the test area: {len(a['left_in_test_area'])}")
        except Exception as ex:                               # noqa: BLE001
            rec["areas"] = {"error": f"{type(ex).__name__}: {ex}"}
        rec["emails"] = self.emails(base["emails"])
        try:
            rec["warehouse"] = self.warehouse_checks(base, rec)
            w = rec["warehouse"]
            self.log(f"    warehouse checks: {len(w['looked'])} table(s) read back in full; findings raised during "
                     f"the case: {len(w['raised'])}")
        except Exception as ex:                               # noqa: BLE001
            rec["warehouse"] = {"error": f"{type(ex).__name__}: {ex}"}
        self._judge(tg, exp, rec)
        self.log(f"    {'PASS' if rec['pass'] else 'FAIL'}" + ("" if rec["pass"] else ": " + "; ".join(rec["why_failed"])))
        return rec

    def _real_world_event(self, tg: dict, base: dict, rec: dict, t1: float) -> None:
        """Correct data about a real event: watch the Business page, then report it as a person does."""
        want = tg["business_expected"] not in ("", "0")

        def new_alerts():
            now = self.dash.business()
            fresh = {k: v for k, v in now["alerts"].items() if k not in base["business"]["alerts"]}
            return (now, fresh) if fresh else None
        got = self.wait_for(new_alerts, self.visible_timeout_s if want else 240, "new business alerts")
        rows, _, _ = self.dash.incidents()
        flagged = [f"{r['what']} ({r['check']})" for r in rows if r["source"] == tg["source"] and r["family"] != "person"
                   and r["id"] not in base["open_ids"]]
        biz = {"expected_in_evaluation": tg["business_expected"], "new": 0, "rules": {}, "examples": [],
               "flagged_as_data_error": flagged}
        if got:
            rec.update(visible_s=round(time.time() - t1, 1), visible_page="/business")
            time.sleep(self.poll_s * 10)                      # every table the rules read has been loaded
            now, fresh = new_alerts() or got
            per: dict = {}
            for a in fresh.values():
                per[a["rule_id"]] = per.get(a["rule_id"], 0) + 1
            biz.update(new=len(fresh), rules={now["names"].get(k, k): n for k, n in per.items()},
                       examples=[a["message"] for a in list(fresh.values())[:3]], alert_ids=sorted(fresh),
                       emailed_at_once={now["names"].get(k, k): "email me at once" in now["treatment"].get(k, "")
                                        for k in per})
            first = next(iter(per))
            rec["business_screenshot"] = self.screenshot(f"/business?show=open&rule={urllib.parse.quote(first)}",
                                                         f"{rec['type']}_business" + ("" if rec["attempt"] == 1 else f"_attempt{rec['attempt']}"))
            self.log(f"    business alerts: {len(fresh)} new ({', '.join(f'{k} {n}' for k, n in biz['rules'].items())}); "
                     f"flagged as a data error: {flagged or 'nothing'}")
        else:
            self.log("    no new business alert became visible")
        rec["business"] = biz
        syn = tg["synthetic"]
        ok, msg = self.dash.post("/report-incident", pipeline_id=syn["pipeline_id"], source_id=syn["source_id"],
                                 period=tg["period"], text=f"{syn['report']}; no detection check fired")
        rec["report"] = {"accepted": ok, "said": msg}
        self.log(f"    reported as a person does: {msg}")

    def _emails(self, tg: dict, exp: dict, base: dict, rec: dict, want: str | None) -> None:
        def about(e):
            return self.about(e, tg["source"], tg["period"])

        def arrived():
            got = [e for e in self.emails(base["emails"]) if e["trigger"] == want and about(e) and e["outcome"] != "pending"]
            return got or None
        if want:
            self.wait_for(arrived, self.email_wait_s, f"the {want} email")
        else:
            time.sleep(self.quiet_email_wait_s)               # one alert scan: an email nobody promised would be here
        new = self.emails(base["emails"])
        mine = [e for e in new if about(e) and e["trigger"] in (STAGED, HUMAN, BROKE)]
        rec["email_expected"] = want or "none"
        rec["email_seen"] = [f"{e['trigger']} ({e['outcome']})" for e in mine]
        rec["email_ok"] = ([e["trigger"] for e in mine] == [want] and mine[0]["outcome"] == "sent") if want else not mine

    def _load_it(self, tg: dict, base: dict, rec: dict, iid: str, name: str) -> None:
        """A new column: "load it" up to the proposal (which the clean-up rejects)."""
        known = self.email_keys()
        t0 = time.time()
        ok, msg = self.dash.post("/incident-action", incident_id=iid, action="load_column")
        doc = {"accepted": ok, "said": msg}
        self.log(f"    load it: {msg}")
        if ok:
            def ended():
                cards = [c for c in self.dash.ready() if iid in c["incidents"]]
                if cards:
                    return {"card": cards[0]}
                rows, _, _ = self.dash.incidents()
                me = next((r for r in rows if r["id"] == iid), None)
                if me and me["state"] not in MOVING and not me["state"].startswith("proposal_ready"):
                    return {"state": me["state"], "latest": self.dash.incident(iid)["latest"]}
                return None
            got = self.wait_for(ended, self.agent_timeout_s, "the proposal that adds the column") or {}
            doc["seconds"] = round(time.time() - t0, 1)
            if got.get("card"):
                c = got["card"]
                doc.update(outcome=f"{READY_LABEL.get(c['decision'], c['decision'])} ready for approval",
                           proposal=c["proposal"], text=f"{c['sub']}. {c['diagnosis'][:400]}",
                           screenshot=self.screenshot("/", name + "_load_it"))

                def mail():
                    return [e for e in self.emails(known) if e["trigger"] == STAGED and self.about(e, tg["source"])
                            and e["outcome"] != "pending"] or None
                self.wait_for(mail, self.email_wait_s, "the FIX STAGED email of the load-it proposal")
                staged = [e for e in self.emails(known) if self.about(e, tg["source"], tg["period"])
                          and e["trigger"] in (STAGED, HUMAN, BROKE)]
                doc["email_seen"] = [f"{e['trigger']} ({e['outcome']})" for e in staged]
                doc["email_ok"] = [e["trigger"] for e in staged] == [STAGED] and staged[0]["outcome"] == "sent"
            else:
                doc.update(outcome="no proposal: " + (got.get("state") or "timed out") + " " + got.get("latest", ""))
            self.log(f"    load it ended after {doc['seconds']} s: {doc['outcome']}")
        rec["load_it"] = doc

    def _clean_up(self, tg: dict, base: dict, rec: dict) -> None:
        done = []
        for c in self.dash.ready():                           # never approved: every proposal is rejected
            ok, msg = self.dash.post("/reject", proposal_id=c["proposal"], reason=self.reason)
            done.append(f"rejected {c['proposal']}: {msg}" if ok else f"could NOT reject {c['proposal']}: {msg}")
        rows, _, wait = self.dash.incidents()
        for r in rows:                                        # the report the sweep filed: its reporter closes it
            if r["family"] == "person" and r["id"] not in base["open_ids"]:
                def closable(iid=r["id"]):
                    rs, _, _ = self.dash.incidents()
                    me = next((x for x in rs if x["id"] == iid), None)
                    return me is None or me["state"] not in MOVING[1:]
                self.wait_for(closable, self.agent_timeout_s, "the report to stop being examined")
                ok, msg = self.dash.post("/incident-action", incident_id=r["id"], action="resolve",
                                         note=f"{self.reason}: the report was filed by the sweep")
                done.append(f"closed the report {r['id']}: {msg}" if ok else f"could NOT close {r['id']}: {msg}")
        if base["business"] is not None:                      # the business alerts the event raised
            now = self.dash.business()
            fresh = [k for k in now["alerts"] if k not in base["business"]["alerts"]]
            closed = sum(self.dash.post("/business/close", alert_id=k, note=f"{self.reason}: raised by an injected event")[0]
                         for k in fresh)
            if fresh:
                done.append(f"closed {closed} of {len(fresh)} business alert(s)")
        t0 = time.time()
        restored = self.restoring()
        said = demo.restore()
        verified = "verified: all" in said and "NOT what it was" not in said
        rec["restore"] = {"verified": verified, "said": next((ln for ln in said.splitlines() if "verified" in ln or "NOT" in ln),
                                                             said.splitlines()[0])}
        self.log("    " + rec["restore"]["said"].strip())
        if not verified:
            rec["cleanup"] = done
            raise Stop(f"the data root is not verified identical after restoring {tg['type']}:\n{said}")

        def clean():
            st = self.clean_state()
            for c in st["ready"]:                             # a proposal that became ready meanwhile
                self.dash.post("/reject", proposal_id=c["proposal"], reason=self.reason)
            # the restored file's own load has finished, for every pipeline that reads it: until then the
            # case is not over, whatever the pages and the table say (a table the injection left as it
            # was, or changed back to, says nothing about a load that is still to come)
            looked["why"] = self.load_to_come(base, restored)
            if looked["why"]:
                return None
            if not st["clean"]:
                looked["why"] = "still open on the pages: " + ", ".join(k for k, v in st.items() if k != "clean" and v)
                return None
            p = self.dash.pipeline(tg["pipeline"])
            if p["run_status"] in ("running", "queued", "failed") or self.table_rows(tg["pipeline"]) != base["rows"]:
                looked["why"] = (f"the latest run of {tg['pipeline']} is {p['run_status']}" if p["run_status"] in
                                 ("running", "queued", "failed") else
                                 f"{tg['pipeline']}'s table does not have the rows it had before the injection")
                return None
            if base.get("content") is not None:               # the same number of rows is not the same rows:
                if time.time() - looked["at"] < self.content_every_s:      # an injection may keep the count
                    return None
                looked["at"] = time.time()
                looked["same"] = self.content(tg["pipeline"]) == base["content"]
                if not looked["same"]:
                    looked["why"] = f"the live table of {tg['pipeline']} is not what it was before the injection"
                    return None
            if base.get("tables") is not None:                # and every other table is what it was
                looked["other"] = self.tables_changed(base)
                if looked["other"]:
                    looked["why"] = "not what it was before the injection: " + ", ".join(looked["other"])
                    return None
            return st
        looked = {"at": 0.0, "same": None, "why": None, "other": []}
        st = self.wait_for(clean, self.clean_timeout_s, "the workspace to be clean again")
        left = None if st else self.clean_state()
        rec["restore"].update(clean=bool(st), clean_s=round(time.time() - t0, 1),
                              rows_after=self.table_rows(tg["pipeline"]), rows_before=base["rows"],
                              restored_files=len(restored["files"]), read_by=sorted(restored["pipelines"]),
                              loads_waited_for=self.loads_since(restored))
        if not st and looked["why"]:
            rec["restore"]["not_clean_because"] = looked["why"]
        if left is not None:
            rec["restore"]["left"] = {k: [json.dumps(x, default=str)[:200] for x in v] for k, v in left.items()
                                      if k != "clean" and v}
            for w in left["waiting"]:                         # what a person can still close from the page
                if "resolve" in w["actions"]:
                    ok, msg = self.dash.post("/incident-action", incident_id=w["incident"], action="resolve",
                                             note=f"{self.reason}: restored, no longer present")
                    done.append(f"had to close {w['incident']} by hand: {msg}")
            again = self.wait_for(clean, 300, "the workspace to be clean after closing by hand")
            if not again:
                rec["cleanup"] = done
                if looked["why"] and looked["same"] is not False:
                    raise Stop(f"the workspace is not clean after restoring {tg['type']}: {looked['why']}")
                if looked["same"] is False:
                    raise Stop(f"after restoring {tg['type']} the live table of {tg['pipeline']} has the row count it "
                               "had before the injection and other content")
                raise Stop(f"the workspace is not clean after restoring {tg['type']}: " + json.dumps(rec["restore"]["left"])[:900])
        if base.get("content") is not None:
            rec["restore"]["content_same"] = looked["same"]
        if base["business"] is not None:                      # an alert raised while the clean data loaded again
            now = self.dash.business()
            late = [k for k in now["alerts"] if k not in base["business"]["alerts"]]
            for k in late:
                self.dash.post("/business/close", alert_id=k, note=f"{self.reason}: raised by an injected event")
            if late:
                done.append(f"closed {len(late)} more business alert(s) after the restore")
        for x in self.dash.feed():                            # seen: the entries this case left in the feed
            if x["key"] and x["source"] == tg["source"] and x["period"] == tg["period"] and _entry(x) not in base["feed"]:
                self.dash.post("/feed/ack", key=x["key"], back="/handled")
        rec["feed_after_restore"] = [f"{x['title']} ({x['kind']}): {x['why']}" for x in self.dash.feed()
                                     if x["source"] == tg["source"] and x["period"] == tg["period"]
                                     and _entry(x) not in base["feed"]][:6]
        rec["cleanup"] = done
        self.log(f"    clean again after {rec['restore']['clean_s']} s" + (f"; {'; '.join(done)}" if done else ""))

    def _judge(self, tg: dict, exp: dict, rec: dict) -> None:
        why = rec["why_failed"]
        if exp["kind"] == "OWN":
            sees = self.cases[rec["type"]].get("sees") or []
            if rec.get("outcome_s") is None:
                why.append(f"no outcome: {rec['observed']}")
            elif sees and not any(c.startswith(tuple(sees)) for c in rec.get("checks") or []):
                why.append(f"expected a finding of {' or '.join(sees)}, saw {', '.join(rec.get('checks') or []) or 'none'}")
        elif rec["observed"] != exp["label"]:
            why.append(f"outcome: expected “{exp['label']}”, saw “{rec['observed']}”")
        if not (rec.get("page") and rec.get("text")):
            why.append("not visible to a person on a page with a plain-language text")
        if rec.get("email_ok") is not True:
            why.append(f"email: expected {rec.get('email_expected', '?')}, the alert log has {rec.get('email_seen') or 'none'}")
        subjects = [e["subject"] for e in rec["emails"]]
        twice = sorted({s for s in subjects if subjects.count(s) > 1})
        if twice:
            why.append("sent twice: " + "; ".join(twice))
        unsent = [e["subject"] for e in rec["emails"] if e["outcome"] != "sent"]
        if unsent:
            rec["notes"].append("not delivered by the mail server: " + "; ".join(unsent))
        r = rec.get("restore") or {}
        if not (r.get("verified") and r.get("clean")):
            why.append("after the restore the workspace did not return to clean by itself"
                       if r.get("verified") else "the data root was not verified identical")
        li = rec.get("load_it")
        if exp["kind"] == "ASK" and "load it" in exp["label"]:
            if not li or "ready for approval" not in str(li.get("outcome")):
                why.append(f"load it did not reach a proposal: {(li or {}).get('outcome') or (li or {}).get('said')}")
            elif li.get("email_ok") is not True:
                why.append(f"load it: expected one FIX STAGED email, the alert log has {li.get('email_seen') or 'none'}")
        ar = rec.get("areas") or {}
        proposed = "ready for approval" in str(rec.get("observed")) or "ready for approval" in str((li or {}).get("outcome"))
        if ar.get("error"):
            why.append(f"the two areas could not be checked: {ar['error']}")
        else:
            if proposed and not ar.get("tries"):
                why.append("a proposal was made but nothing was seen in the test area")
            if ar.get("live_changed_outside_a_normal_load"):
                why.append("live changed outside a normal load: " + "; ".join(ar["live_changed_outside_a_normal_load"])[:400])
            if ar.get("left_in_test_area"):
                why.append("the test area was not clean afterwards: " + ", ".join(ar["left_in_test_area"])[:300])
        w = rec.get("warehouse") or {}
        if w.get("error"):
            why.append(f"the warehouse checks could not look: {w['error']}")
        elif w.get("raised"):
            why.append("the warehouse checks raised a finding: " + "; ".join(w["raised"])[:400])
        rec["pass"] = not why

    # -- all of them
    def run(self, types: list) -> list:
        known = self.load()
        used = sum(r.get("agent_expected", 0) for r in known)
        for t in types:
            if t not in self.cases or not self.cases[t].get("mode"):
                self.log(f"[sweep] {t}: no case (not detected in the evaluation)")
                continue
            tg = self.target(t)
            need = int(tg["expected"]["agent"] or bool(tg["synthetic"])) + int(tg["expected"]["kind"] == "ASK")
            if self.max_agent_runs is not None and used + need > self.max_agent_runs:
                self.log(f"[sweep] stopping before {t}: it would take the healing-agent runs to {used + need}, "
                         f"over the {self.max_agent_runs} allowed")
                break
            attempt = 1 + sum(1 for r in known if r["type"] == t)
            try:
                rec = self.run_case(t, attempt)
            except Stop as ex:
                self.log(f"[sweep] STOPPED at {t}: {ex}")
                known.append({"type": t, "attempt": attempt, "expected": tg["expected"]["label"], "pass": False,
                              "observed": "the sweep stopped", "why_failed": [str(ex)[:1500]], "stopped": True,
                              "agent_expected": need})
                self.save(known)
                raise
            rec["agent_expected"] = need
            used += need
            known.append(rec)
            self.save(known)
        return known

    def load(self) -> list:
        f = self.out / "results.json"
        return json.loads(f.read_text()) if f.is_file() else []

    def save(self, recs: list) -> None:
        (self.out / "results.json").write_text(json.dumps(recs, indent=1, default=str))
        (self.out / "table.md").write_text(table_md(recs, [t for t in self.cases if self.cases[t].get("mode")]))
        with open(self.out / "timings.csv", "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["type", "attempt", "pass", "inject_seconds", "seconds_to_visible", "visible_page",
                        "seconds_to_outcome", "outcome_page", "load_it_seconds", "seconds_to_clean_after_restore",
                        "load", "emails"])
            for r in recs:
                w.writerow([r["type"], r["attempt"], "pass" if r.get("pass") else "fail", r.get("inject_seconds", ""),
                            r.get("visible_s", ""), r.get("visible_page", ""), r.get("outcome_s", ""), r.get("page", ""),
                            (r.get("load_it") or {}).get("seconds", ""), (r.get("restore") or {}).get("clean_s", ""),
                            (r.get("load") or {}).get("state", ""),
                            "; ".join(f"{e['trigger']}: {e['subject']} [{e['outcome']}]" for e in r.get("emails") or [])])


def table_md(recs: list, order: list) -> str:
    by: dict = {}
    for r in recs:
        by.setdefault(r["type"], []).append(r)

    def cell(v):
        return str("" if v is None else v).replace("|", "/").replace("\n", " ")
    out = ["# Live sweep: every evaluated case through the running workspace", "",
           "| " + " | ".join(COLUMNS) + " |", "|" + "---|" * len(COLUMNS)]
    first_pass = fixed = failing = 0
    for t in order:
        rs = by.get(t)
        if not rs:
            out.append(f"| {t} | | not run | | | | | | | |")
            continue
        a, z = rs[0], rs[-1]
        mail = (z.get("email_expected", "") + ": " + (", ".join(z.get("email_seen") or []) or "none in the log")
                + (" ✔" if z.get("email_ok") else " ✘")) if "email_expected" in z else ""
        rest = z.get("restore") or {}
        clean = ("yes" if rest.get("verified") and rest.get("clean") else "NO") + (
            f" ({rest.get('clean_s')} s)" if rest.get("clean_s") is not None else "")
        after = "" if len(rs) == 1 else ("pass" if z.get("pass") else "fail") + f" (attempt {z['attempt']})"
        first_pass += bool(a.get("pass"))
        fixed += bool(len(rs) > 1 and not a.get("pass") and z.get("pass"))
        failing += not z.get("pass")
        out.append("| " + " | ".join(cell(x) for x in (
            t, z.get("expected"), z.get("observed"), z.get("page") or z.get("visible_page"), z.get("visible_s"),
            z.get("outcome_s"), mail, clean, "pass" if a.get("pass") else "FAIL", after)) + " |")
    out += ["", f"Passed on the first pass: {first_pass}. Passed after a fix: {fixed}. Still failing: {failing}. "
                f"Not run: {sum(1 for t in order if t not in by)}.", ""]
    for t in order:
        for r in by.get(t, []):
            if not r.get("pass"):
                out.append(f"- {t} (attempt {r['attempt']}): " + "; ".join(r.get("why_failed") or ["?"]))
    said = [(t, by[t][-1]["areas"]) for t in order if by.get(t) and (by[t][-1].get("areas") or {}).get("storage")]
    if said:
        out += ["", "## The test area and the live area", ""]
        for t, a in said:
            out.append(f"- {t} ({a['storage']}): {len(a['tries'])} try/tries ran in the test area; live changed by a normal "
                       f"load: {', '.join(a['live_changed']) or 'no table'}; changed any other way: "
                       f"{'; '.join(a['live_changed_outside_a_normal_load']) or 'nothing'}; left in the test area "
                       f"afterwards: {', '.join(a['left_in_test_area']) or 'nothing'}.")
    looked = [(t, by[t][-1]["warehouse"]) for t in order if by.get(t) and "looked" in (by[t][-1].get("warehouse") or {})]
    if looked:
        out += ["", "## The warehouse checks", ""]
        for t, w in looked:
            out.append(f"- {t}: read back in full afterwards: {', '.join(w['looked']) or 'no table'}; findings raised "
                       f"during the case: {'; '.join(w['raised']) or 'none'}.")
    return "\n".join(out) + "\n"


def run(types: str = "all", out: Path | None = None, max_agent_runs: int | None = None, log=print,
        reason: str | None = None) -> str:
    from .. import workspace as W
    from ..service import service_state
    ws = W.resolve()
    if service_state(ws) is None:
        raise SystemExit("sweep: the workspace is not running; start it with `pa up --detach`")
    out = Path(out) if out else (S.RESULTS_DIR / "live_sweep" if S.RESULTS_DIR else Path(ws.state) / "live_sweep")
    sw = Sweep(ws, out, log=log, max_agent_runs=max_agent_runs, reason=reason)
    order = [t for t in sw.cases if sw.cases[t].get("mode")]
    chosen = order if types in ("", "all") else [t.strip() for t in types.split(",") if t.strip()]
    unknown = [t for t in chosen if t not in sw.cases]
    if unknown:
        raise SystemExit(f"sweep: no such type: {', '.join(unknown)} (`pa evaluation demo list`)")
    try:
        recs = sw.run(chosen)
    except Stop as ex:
        return table_md(sw.load(), order) + f"\nSTOPPED: {ex}\n"
    return table_md(recs, order)
