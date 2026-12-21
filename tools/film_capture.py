"""Screens of the running system for a short product film (briefs F1, F2): real states only, in the
Chrome on this computer (channel="chrome"), 1440 x 810 at device scale 2 (PNG 2880 x 1620).

    ../.venv/bin/python tools/film_capture.py <command> ...

    shot NAME [--path P] [--full] [--scroll SEL] ...   one shot of a page (GET only); NAME from SHOTS or free
    switcher NAME                                      Home with the workspace switcher opened (a click, no navigation)
    grafana NAME --path P [--full]                     a page of Grafana (127.0.0.1:3000), its panels drawn
    dash-ask                                           D03-D07: ask for a dashboard on the page, wait for the draft
    dash-accept ID                                     press Accept on a draft (refused unless the tables are on this computer)
    probe PATH [--engineer]                            what is on a page, with positions (to choose boxes)
    airflow NAME                                       Airflow's list of DAGs, signed in
    wait-home (finding|listed|healthy|waiting) [--since T]    poll Home until it shows that state; prints the seconds
    wait-proposal [--timeout S]                        poll Proposals until one is awaiting approval
    ask                                                the assistant sequence A30-A36, in one tab
    reject REVIEW_PATH --reason TEXT                   A40: the reject box filled in (shot), then submitted
    setup STEP ...                                     one step of the setup conversation, as a person does it
    fact KEY VALUE                                     a measured value into facts.json

--out DIR (default evaluation/film2) and --folder (P1, P2, P3) say where. Every shot is written to
<out>/<folder>/<file>.png and recorded in <out>/shots.json (file, workspace,
view, url, real clock time, note, boxes: label -> position and size in CSS pixels in the shot); every app shot
also boxes each item of the left menu, the Everyday / Engineer switch and the workspace button. The
only presses this tool makes are the ones a command names: "ask" sends questions and presses Confirm
on the card that opens New pipeline (never Generate); "dash-ask" sends one dashboard request
(never Accept or Discard); "reject" rejects one proposal; "setup" answers
the setup conversation. Nothing approves anything.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
import time
import urllib.request
from pathlib import Path

from playwright.sync_api import sync_playwright

OUT = Path.home() / "Desktop/IBA/5th_Semester/MS_Project/evaluation/film2"
GRAFANA = "http://127.0.0.1:3000"
BASE = "http://localhost:8099"
VIEW = {"width": 1440, "height": 810}

# name: (path, engineer view, full page too, boxes {label: [selectors, first visible wins]}, note)
SHOTS = {
    "A01_home_healthy": ("/", False, False, {
        "headline": [".hero .in"], "vitals": [".hero .vitals"], "your_data": ["#data"], "activity": ["#activity"]},
        "Home, everyday view: the data is healthy, nothing needs you"),
    "A02_data": ("/data", False, True, {
        "headline": ["main h1"], "tables": ["#data-list"], "first_row": ["#data-list a.row"]},
        "Data, Tables tab: every ready-to-use table"),
    "A03_data_map": ("/data?pick=t:delivery_performance#relate", False, False, {
        "map": ["#relate"], "picked": ["#relate rect.f"]},
        "Data, How tables relate, with Delivery performance picked"),
    "A04_pipelines": ("/pipelines", True, True, {
        "headline": ["main h1"], "pipelines_table": ["#pipe-list"]},
        "Engineer view, Pipelines: the 14 pipelines and their last runs"),
    "A05_pipeline_detail": ("/pipeline/delivery_performance", True, True, {
        "headline": ["main h1"], "contract": ["section.card|Contract"], "last_load": ["section.card|Last load"],
        "tables": ["section.card|Tables"], "latest_run": ["section.card|Latest run"]},
        "Engineer view, the delivery_performance pipeline"),
    "A07_health_ingestion": ("/health/ingestion?range=30d", False, False, {
        "headline": ["main h1"], "chart": ["section.card|Files expected"], "by_source": ["section.card|Arrival by source"]},
        "Health, Ingestion, last 30 days"),
    "A08_health_quality": ("/health/quality", False, False, {
        "headline": ["main h1"], "checks_chart": ["section.card|Checks run per day"],
        "found_chart": ["section.card|Found and settled"], "coverage": ["section.card|Which checks watch"]},
        "Health, Quality"),
    "A09_guarantees": ("/governance?tab=guarantees", False, False, {
        "headline": ["main h1"], "guarantees": ["main section.card .rows"], "first_guarantee": ["main section.card .rows .row"]},
        "Governance, Guarantees"),
    "A10_evaluation": ("/system?tab=evaluation", True, False, {
        "headline": ["main h1"], "results_table": ["main table"], "detection_row": ["main table tr:nth-child(2)"]},
        "Engineer view, System, Evaluation"),
    "A21_home_needs_you": ("/", False, False, {
        "headline": [".hero .in"], "vitals": [".hero .vitals"], "needs_you": ["#needs", ".needs", "#top + section"]},
        "Home, everyday view: the finding of the injected fault shows"),
    "A22_overview_open": ("/overview", True, False, {"headline": ["main h1"]},
                          "Engineer view, Overview, with the open incident"),
    "A23_incidents_open": ("/incidents", True, False, {"headline": ["main h1"], "incident_row": ["main tbody tr"]},
                           "Engineer view, Incidents, Open tab"),
    "A25_proposals_awaiting": ("/proposals", True, False, {"headline": ["main h1"], "proposal_row": ["main tbody tr", "main .row"]},
                               "Engineer view, Proposals, Awaiting approval"),
    "A27_home_waiting": ("/", False, False, {
        "headline": [".hero .in"], "needs_you": ["#needs", ".needs", "#top + section"]},
        "Home, everyday view: the fix waits for the person"),
    "A41_proposals_history": ("/proposals?tab=history", True, False, {"headline": ["main h1"], "proposal_row": ["main tbody tr"]},
                              "Engineer view, Proposals, History, with the rejected attempt"),
    "A42_home_healthy_again": ("/", False, False, {
        "headline": [".hero .in"], "vitals": [".hero .vitals"]},
        "Home, everyday view: healthy again after the restore"),
    "A43_decision_record": ("/governance?tab=record", False, False, {"headline": ["main h1"], "record_row": ["main tbody tr"]},
                            "Governance, Decision record, with the rejection"),
}

CARDS = {"cards": ["main section.card"]}
DASH_ID = "delivery-performance-3f45a5"          # supply_chain's live dashboard, "Delivery performance"

SHOTS.update({                                    # brief F2
    "X_home_switcher": ("/", False, False, {"switcher_menu": ["aside.side .pop"], "workspace_list": ["aside.side .pop"]},
                        "Home with the workspace switcher open"),
    "D01_dashboards_list": ("/dashboards", False, False, {
        "dashboards": ["#dashboards"], "live_dashboard": ["#dashboards .row.dash"], "ask_button": ["a.btn[href='/dashboards/ask']"],
        "remove_button": ["#dashboards button.btn"], "where": ["#where"]},
        "Dashboards: the live dashboard Delivery performance"),
    "D02_dashboard_page": (f"/dashboards/{DASH_ID}", False, True, {
        "summary": ["#decide"], "open_in_grafana": ["#decide a.btn.primary"], "change_button": ["#decide a.btn.ghost"],
        "first_chart": ["section.chartdef"], "charts": ["#charts"]},
        "The app's page for Delivery performance: what it shows, each chart's sentence, Open in Grafana"),
    "X_activity": ("/activity", False, False, {"cards": ["main section.card"], "first_row": ["main .row"]},
                   "Activity: what the system did, newest first"),
    "X_settings": ("/settings?s=sources", False, False, {"sections": ["main nav.subnav", "main .snav", "main aside"],
                   "sources": ["main section.card"], "first_source": ["main section.card .row"]},
                   "Settings, Sources"),
    "S1_settings_storage": ("/settings?s=storage", False, False, {
        "where_kept": ["main section.card|Where your tables are kept"], "allowance": ["main section.card|Free allowance"],
        "test_and_live": ["main section.card|Where your tables are kept"]},
        "Settings, Storage: BigQuery, with its test area and live area"),
    "S2_settings_visualization": ("/settings?s=visualization", False, False, {"cards": ["main section.card"]},
                                  "Settings, Visualization: Grafana"),
    "X_e_overview": ("/overview", True, False, {"tiles": ["main .tiles", "main .tile"], "cards": ["main section.card"]},
                     "Engineer view, Overview"),
    "A05b_pipeline_models": ("/pipeline/delivery_performance", True, False, {
        "models": ["section.card|Models", "section.card|dbt", "section.card|Tables"], "checks": ["section.card|Checks", "section.card|Tests"]},
        "Engineer view, delivery_performance scrolled to its dbt models (raw, cleaned, ready) and checks"),
    "X_e_new_pipeline": ("/new", True, False, {"form": ["main form"], "steps": ["main .steps", "main ol"]},
                         "Engineer view, New pipeline, step 1, nothing chosen"),
    "X_e_incidents_resolved": ("/incidents?tab=resolved", True, False, {"tabs": ["main nav.tabs"], "incident_row": ["main tbody tr", "main .row"]},
                               "Engineer view, Incidents, Resolved"),
    "X_e_proposals_history": ("/proposals?tab=history", True, False, {"tabs": ["main nav.tabs"], "proposal_row": ["main tbody tr", "main .row"]},
                              "Engineer view, Proposals, History"),
    "X_e_rules": ("/rules?tab=policy", True, False, {"tabs": ["main nav.tabs"], "cards": ["main section.card"]},
                  "Engineer view, Rules, Policy"),
    "E1_system_storage": ("/system?tab=storage", True, False, {"tabs": ["main nav.tabs"], "cards": ["main section.card"]},
                          "Engineer view, System, Storage"),
    "E2_system_dashboards": ("/system?tab=dashboards", True, False, {"tabs": ["main nav.tabs"], "cards": ["main section.card"]},
                             "Engineer view, System, Dashboards"),
    "A21a_home_first_sign": ("/", False, False, {
        "headline": [".hero .in"], "vitals": [".hero .vitals"], "needs_you": ["#needs", ".needs", "#top + section"]},
        "Home, everyday view: the headline has changed, a few seconds after the fault was injected"),
    "H02_home_draft_waiting": ("/", False, False, {
        "headline": [".hero .in"], "vitals": [".hero .vitals"], "needs_you": ["#needs", ".needs", "#top + section"],
        "dashboard_item": ["a[href^='/dashboards/']"]},
        "Home: the low-priority 'A dashboard is ready for you to review'"),
})
for _k in ("A21_home_needs_you", "A27_home_waiting", "A42_home_healthy_again", "A01_home_healthy"):
    SHOTS[_k][3].setdefault("needs_you", ["#needs", ".needs", "#top + section"])

QUIET_JS = """() => { if (document.activeElement && document.activeElement !== document.body) document.activeElement.blur();
  for (const d of document.querySelectorAll('details.pillpop[open]')) d.open = false; }"""

BOX_JS = """(sels) => {
  for (const s0 of sels) {
    const [s, txt] = s0.split('|');                     // "selector|Text": the first whose text starts so
    let els; try { els = document.querySelectorAll(s) } catch (e) { continue }
    for (const el of els) { const r = el.getBoundingClientRect();
      if (txt && !(el.innerText || '').trim().startsWith(txt)) continue;
      if (r.width > 0 && r.height > 0 && getComputedStyle(el).visibility !== 'hidden')
        return {x: Math.round(r.left), y: Math.round(r.top), w: Math.round(r.width), h: Math.round(r.height),
                doc_y: Math.round(r.top + window.scrollY), sel: s0} } }
  return null }"""

# what every app shot boxes: the left menu item by item, the view switch, the workspace button, the clock pill
COMMON_JS = """() => { const out = {};
  const put = (label, el) => { if (!el) return; const r = el.getBoundingClientRect(); if (!r.width || !r.height) return;
    out[label] = {x: Math.round(r.left), y: Math.round(r.top), w: Math.round(r.width), h: Math.round(r.height),
                  doc_y: Math.round(r.top + scrollY), sel: label} };
  for (const a of document.querySelectorAll('aside.side nav.nav a'))
    put('menu_' + (a.innerText || '').trim().split('\\n')[0].replace(/\\s*\\d+$/, '').toLowerCase().replace(/[^a-z0-9]+/g, '_'), a);
  put('menu', document.querySelector('aside.side nav.nav'));
  put('switch_everyday', document.getElementById('view-everyday'));
  put('switch_engineer', document.getElementById('view-engineer'));
  put('workspace_button', document.querySelector('aside.side button.ws'));
  put('clock_pill', document.getElementById('replay-pill'));
  put('headline', document.querySelector('main h1'));
  return out }"""

PROBE_JS = """() => { const out = [];
  for (const el of document.querySelectorAll('main h1, main h2, main h3, main section, main .card, main table, main form, main details, main button, main summary, main canvas, main .row, main .chip, main [id], #asst, #asst *[class]')) {
    const r = el.getBoundingClientRect(); if (!r.width || !r.height) continue;
    let s = el.tagName.toLowerCase() + (el.id ? '#' + el.id : '') + (typeof el.className === 'string' && el.className.trim() ? '.' + el.className.trim().split(/\\s+/).join('.') : '');
    out.push(`${Math.round(r.left)},${Math.round(r.top + scrollY)} ${Math.round(r.width)}x${Math.round(r.height)}  ${s}  ${(el.innerText||'').trim().replace(/\\s+/g,' ').slice(0,90)}`) }
  return out }"""


# ---------------------------------------------------------------- records

def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def _load(name: str) -> dict | list:
    p = OUT / name
    return json.loads(p.read_text()) if p.exists() else ({} if name == "facts.json" else [])


def record(entry: dict) -> None:
    shots = [s for s in _load("shots.json") if s["file"] != entry["file"]]
    shots.append(entry)
    shots.sort(key=lambda s: s["file"])
    (OUT / "shots.json").write_text(json.dumps(shots, indent=1, ensure_ascii=False))


def fact(key: str, value) -> None:
    f = _load("facts.json")
    f[key] = value
    (OUT / "facts.json").write_text(json.dumps(f, indent=1, ensure_ascii=False))


def workspace_name(base: str) -> str:
    try:
        with urllib.request.urlopen(base + "/", timeout=30) as r:
            m = re.search(r'<div class="nm">([^<]+)</div>', r.read().decode("utf-8", "replace"))
        return m.group(1) if m else ""
    except Exception:                                                       # noqa: BLE001
        return ""


# ---------------------------------------------------------------- the browser

class Film:
    def __init__(self, p, base: str, engineer: bool):
        self.base = base
        self.browser = p.chromium.launch(channel="chrome", headless=True)
        self.ctx = self.browser.new_context(viewport=VIEW, device_scale_factor=2)
        self.ctx.add_cookies([{"name": "pa_engineer", "value": "1" if engineer else "0", "url": base}])
        self.engineer = engineer
        self.page = self.ctx.new_page()
        self.ws = workspace_name(base)

    def go(self, path: str, wait_for: str | None = None) -> None:
        url = path if path.startswith("http") else self.base + path
        self.page.goto(url, wait_until="load", timeout=120_000)
        self.settle(wait_for)

    def settle(self, wait_for: str | None = None) -> None:
        try:
            self.page.wait_for_load_state("networkidle", timeout=15_000)
        except Exception:                                                   # noqa: BLE001
            pass
        if wait_for:
            self.page.wait_for_selector(wait_for, timeout=60_000)
        self.page.evaluate("document.fonts ? document.fonts.ready : null")
        self.page.wait_for_timeout(1200)                                    # charts finish drawing

    def scroll_to(self, sel: str, offset: int = 104) -> None:
        self.page.evaluate("([s, o]) => { const el = document.querySelector(s); if (el) window.scrollTo(0, el.getBoundingClientRect().top + scrollY - o) }",
                           [sel, offset])
        self.page.wait_for_timeout(500)

    def boxes(self, spec: dict, full: bool = False, common: bool = True) -> dict:
        out = {}
        found = [(label, b) for label, b in self.page.evaluate(COMMON_JS).items()] if common else []
        found += [(label, self.page.evaluate(BOX_JS, sels)) for label, sels in spec.items()]
        for label, b in found:
            if not b:
                continue
            if full:
                b = {"x": b["x"], "y": b["doc_y"], "w": b["w"], "h": b["h"], "sel": b["sel"]}
            else:
                if b["y"] + b["h"] <= 0 or b["y"] >= VIEW["height"]:
                    continue                                                # not on screen
                b = {k: b[k] for k in ("x", "y", "w", "h", "sel")}
            out[label] = b
        return out

    def shoot(self, folder: str, name: str, note: str, spec: dict, full: bool = False, quiet: bool = True,
              extra: dict | None = None, file: str | None = None, common: bool = True) -> dict:
        if quiet:
            self.page.evaluate(QUIET_JS)
        self.page.mouse.move(VIEW["width"] - 2, VIEW["height"] - 2)         # nothing under the pointer is hovered
        (OUT / folder).mkdir(parents=True, exist_ok=True)
        file = file or (f"{name}_full.png" if full else f"{name}.png")
        taken = now()
        self.page.screenshot(path=str(OUT / folder / file), full_page=full)
        e = {"file": f"{folder}/{file}", "workspace": self.ws, "view": "engineer" if self.engineer else "everyday",
             "url": self.page.url, "taken_at": taken, "note": note + (" (full page)" if full else ""),
             "boxes": self.boxes(spec, full=full, common=common), "boxes_in": "CSS px of the full page" if full else "CSS px of the viewport"}
        if extra:
            e.update(extra)
        record(e)
        print(f"{file}  {self.page.url}  boxes={list(e['boxes'])}", flush=True)
        return e

    def close(self) -> None:
        self.browser.close()


def press(page, sel: str) -> None:
    """Press without moving the pointer there (so nothing stays hovered)."""
    page.locator(sel).first.evaluate("el => el.click()")


# ---------------------------------------------------------------- commands

def cmd_shot(a) -> int:
    path, eng, full, spec, note = SHOTS.get(a.name, (None, False, False, {}, ""))
    path = a.path or path
    eng = a.engineer or eng
    full = a.full or full
    note = a.note or note
    for b in a.box or []:
        label, sel = b.split("=", 1)
        spec = {**spec, label: [sel]}
    if a.full_only:
        full = False
    with sync_playwright() as p:
        f = Film(p, a.base, eng)
        f.go(path, a.wait_for)
        if a.press:                                                     # a "For engineers" fold a person opens
            for s in a.press:
                f.page.locator(s).first.evaluate("el => el.click()")
                f.page.wait_for_timeout(400)
        for sel in a.open or []:                                        # a disclosure a person opens
            f.page.evaluate("s => { for (const d of document.querySelectorAll(s)) d.open = true }", sel)
            f.page.wait_for_timeout(300)
        if a.scroll_js:
            f.page.evaluate(a.scroll_js)
            f.page.wait_for_timeout(500)
        elif a.scroll:
            f.scroll_to(a.scroll, a.offset)
        if a.full_only:
            f.page.evaluate("window.scrollTo(0, 0)")
            f.shoot(a.folder, a.name, note, spec, full=True, file=f"{a.name}.png")
        else:
            f.shoot(a.folder, a.name, note, spec)
        if full:
            f.page.evaluate("window.scrollTo(0, 0)")
            f.shoot(a.folder, a.name, note, spec, full=True)
        f.close()
    return 0


def cmd_probe(a) -> int:
    with sync_playwright() as p:
        f = Film(p, a.base, a.engineer)
        f.go(a.path)
        print("page height", f.page.evaluate("document.documentElement.scrollHeight"))
        for line in f.page.evaluate(PROBE_JS):
            print(line)
        f.close()
    return 0


def cmd_airflow(a) -> int:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from pipeline_agent import workspace as W
    ws = W.load(Path(a.workspace))
    user, pw = str(ws.airflow.get("admin_user", "admin")), str(ws.airflow.get("admin_password", "admin"))
    with sync_playwright() as p:
        f = Film(p, a.base, False)
        f.ws = ws.name
        f.page.goto("http://localhost:8080/login/", wait_until="load")
        f.page.fill("#username", user)
        f.page.fill("#password", pw)
        f.page.locator("input[type=submit]").evaluate("el => el.click()")
        f.page.wait_for_url(re.compile(r".*/home.*"), timeout=60_000)
        f.settle("table.table-hover:not(.dataset-events) tbody tr")
        f.shoot(a.folder, a.name, "Airflow, the list of DAGs, signed in", {
            "dag_list": ["table.table-hover:not(.dataset-events)"], "first_dag": ["table.table-hover:not(.dataset-events) tbody tr"], "headline": ["h2"]}, extra={"view": "airflow"})
        f.close()
    return 0


def _home_state(base: str) -> dict:
    req = urllib.request.Request(base + "/", headers={"Cookie": "pa_engineer=0"})
    with urllib.request.urlopen(req, timeout=60) as r:
        t = r.read().decode("utf-8", "replace")
    h1 = re.search(r"<h1>([^<]*)</h1>", t)
    return {"h1": h1.group(1) if h1 else "", "review": re.findall(r'href="(/review/[^"?#]+)', t), "html": t}


def cmd_wait_home(a) -> int:
    since = dt.datetime.fromisoformat(a.since) if a.since else None
    t0 = time.monotonic()
    while time.monotonic() - t0 < a.timeout:
        s = _home_state(a.base)
        h1 = s["h1"]
        ok = {"healthy": "healthy" in h1.lower() and "nothing needs you" in s["html"],
              "finding": "healthy" not in h1.lower(),
              "waiting": bool(s["review"]),
              # brief F2: a finding is listed under "Needs you" (not the low-priority dashboard draft) or "being worked on"
              "listed": bool(re.search(r'<div class="need(?! low)', s["html"])) or "being worked on" in s["html"].lower()}[a.state]
        if ok:
            secs = (dt.datetime.now().astimezone() - since).total_seconds() if since else time.monotonic() - t0
            print(json.dumps({"state": a.state, "h1": h1, "review": s["review"][:3], "seconds": round(secs, 1), "at": now()}))
            return 0
        time.sleep(a.every)
    print(json.dumps({"state": a.state, "timeout": True, "h1": h1}))
    return 1


def cmd_wait_proposal(a) -> int:
    t0 = time.monotonic()
    while time.monotonic() - t0 < a.timeout:
        req = urllib.request.Request(a.base + "/proposals", headers={"Cookie": "pa_engineer=1"})
        with urllib.request.urlopen(req, timeout=60) as r:
            t = r.read().decode("utf-8", "replace")
        rv = sorted(set(re.findall(r'href="(/review/[^"?#]+)', t)))
        if rv:
            print(json.dumps({"review": rv, "at": now(), "waited_s": round(time.monotonic() - t0)}))
            return 0
        time.sleep(a.every)
    print(json.dumps({"timeout": True, "waited_s": round(time.monotonic() - t0)}))
    return 1


ASK_SPEC = {"panel": ["#asst"], "question": ["#asst .q:last-of-type", "#asst textarea"],
            "answer": ["#asst .a:last-of-type"], "sources": ["#asst .a:last-of-type .src"],
            "confirm_card": ["#asst .a:last-of-type .acard"], "input": ["#asst textarea"]}

Q1 = "What needs my attention right now?"
Q2 = "What would this fix change, and how was it tested?"
Q3 = "Build me a table of late shipments per carrier from the shipment tracking events."


def _send(f: Film, q: str) -> float:
    pg = f.page
    pg.evaluate("document.getElementById('asst-body').removeAttribute('data-ms')")
    pg.fill("#asst textarea", q)
    t0 = time.monotonic()
    pg.press("#asst textarea", "Enter")
    pg.wait_for_selector("#asst .think", state="attached", timeout=10_000)
    return t0


def _answered(f: Film, t0: float) -> float:
    f.page.wait_for_function("document.getElementById('asst-body').hasAttribute('data-ms')", timeout=300_000)
    s = round(time.monotonic() - t0, 1)
    f.settle()
    return s


def _answer_record(f: Film) -> dict:
    a = f.page.locator("#asst .a").last
    return {"text": a.inner_text(), "sources": [x.get_attribute("href") for x in a.locator(".src a").all()],
            "cards": [c.inner_text() for c in a.locator(".acard").all()]}


def cmd_ask(a) -> int:
    log = []
    with sync_playwright() as p:
        f = Film(p, a.base, False)
        f.go("/")
        press(f.page, "#ask-open")
        f.page.wait_for_selector("#asst .sugg a")
        f.settle()
        f.shoot(a.folder, "A30_ask_empty", "Home with the Ask panel open, nothing asked yet", ASK_SPEC)
        f.page.fill("#asst textarea", Q1)
        f.shoot(a.folder, "A31_ask_q1_typed", f'The first question typed, not sent: "{Q1}"', ASK_SPEC, quiet=False)
        t0 = _send(f, Q1)
        f.page.wait_for_timeout(700)
        f.shoot(a.folder, "A32_ask_q1_thinking", "Just after sending: the assistant is looking at the data",
                {**ASK_SPEC, "thinking": ["#asst .think"]})
        s1 = _answered(f, t0)
        r = _answer_record(f)
        log.append({"q": Q1, "browser_s": s1, **r})
        fact("A33_answer_seconds", s1)
        f.shoot(a.folder, "A33_ask_q1_answer", f"The complete answer to the first question, with its sources ({s1} s)",
                ASK_SPEC, extra={"answer_seconds": s1})
        t0 = _send(f, Q2)
        s2 = _answered(f, t0)
        r = _answer_record(f)
        log.append({"q": Q2, "browser_s": s2, **r})
        fact("A34_answer_seconds", s2)
        f.page.evaluate("() => { const b = document.getElementById('asst-body'); const q = b.querySelectorAll('.q'); "
                        "if (q.length) q[q.length-1].scrollIntoView({block: 'start'}) }")
        f.page.wait_for_timeout(400)
        f.shoot(a.folder, "A34_ask_q2_answer", f'The complete answer to "{Q2}" ({s2} s)', ASK_SPEC,
                extra={"answer_seconds": s2})
        card = None
        for attempt in (1, 2):
            t0 = _send(f, Q3)
            s3 = _answered(f, t0)
            r = _answer_record(f)
            log.append({"q": Q3, "attempt": attempt, "browser_s": s3, **r})
            last = f.page.locator("#asst .a").last
            if last.locator(".acard button[value=confirm]").count():
                card = last
                fact("A35_card_seconds", s3)
                fact("A35_attempts", attempt)
                break
        (OUT / a.folder / "assistant_run.json").write_text(json.dumps(log, indent=1, ensure_ascii=False))
        if card is None:
            print("no confirm card after two tries: A35 and A36 skipped", flush=True)
            f.close()
            return 2
        card.locator(".acard").first.scroll_into_view_if_needed()
        f.page.wait_for_timeout(400)
        f.shoot(a.folder, "A35_ask_build_card", "The confirm card the assistant prepared for the new table", ASK_SPEC,
                extra={"answer_seconds": s3})
        card.locator(".acard button[value=confirm]").first.evaluate("el => el.click()")
        f.page.wait_for_url("**/new?**", timeout=60_000)
        f.settle()
        log.append({"opened": f.page.url})
        (OUT / a.folder / "assistant_run.json").write_text(json.dumps(log, indent=1, ensure_ascii=False))
        spec = {"headline": ["main h1"], "form": ["main form"], "generate_button": ["button:has-text('Generate')"]}
        f.engineer = f.page.evaluate("document.body.dataset.view") != "plain"
        f.shoot(a.folder, "A36_new_pipeline_filled", "New pipeline, filled in from the confirmed card (Generate not pressed)", spec)
        f.page.evaluate("window.scrollTo(0, 0)")
        f.shoot(a.folder, "A36_new_pipeline_filled", "New pipeline, filled in from the confirmed card (Generate not pressed)",
                spec, full=True)
        f.go("/")                                                           # leave the page
        f.close()
    return 0


def cmd_reject(a) -> int:
    with sync_playwright() as p:
        f = Film(p, a.base, True)
        f.go(a.review)
        summ = f.page.locator("details.ask > summary", has_text="Reject").first
        summ.evaluate("el => el.click()")
        box = f.page.locator("details.ask[open] textarea").first
        box.fill(a.reason)
        f.page.locator("details.ask[open]").first.scroll_into_view_if_needed()
        f.page.wait_for_timeout(400)
        spec = {"reject_box": ["details.ask[open] .askbox"], "reason": ["details.ask[open] textarea"],
                "reject_button": ["details.ask[open] button[type=submit]"], "decision": ["#decide"]}
        f.shoot(a.folder, "A40_reject_reason", f'Reject pressed, the reason typed: "{a.reason}" (before submitting)', spec,
                quiet=False)
        if a.submit:
            btn = f.page.locator("details.ask[open] button[type=submit]").first
            with f.page.expect_navigation(timeout=120_000):
                btn.evaluate("el => el.click()")
            f.settle()
            print("submitted; now at", f.page.url, flush=True)
            print(f.page.locator("main").inner_text()[:600], flush=True)
        f.close()
    return 0


# ---------------------------------------------------------------- the setup conversation (part B)

def cmd_setup(a) -> int:
    """One step, as a person does it on the page. Step: look | data PATH | local | say TEXT |
    correct KEY TEXT | confirm | decide | build | wait-build. --shot NAME takes the screen after it."""
    with sync_playwright() as p:
        f = Film(p, a.base, False)
        f.go("/setup")
        pg = f.page
        t0 = time.monotonic()
        def go(sel: str) -> None:
            with pg.expect_navigation(timeout=a.timeout * 1000):
                pg.locator(sel).first.evaluate("el => el.click()")
        if a.tick or a.see:                                             # brief F2: "What do you want to see?"
            for q in a.tick or []:
                pg.locator("#see-suggested label.opt", has_text=q).first.locator("input").evaluate(
                    "el => { el.checked = true; el.dispatchEvent(new Event('change', {bubbles: true})) }")
            if a.see:
                pg.locator("#see-text").press_sequentially(a.see, delay=15)   # typed, key by key, as a person does
            # brief X4, 3.1: "Skip for now" is not ticked by default and is left untouched; an answer and Skip
            # exclude each other on the page. It must be unticked here, or the run stops.
            if pg.locator("input[name=see_skip]").evaluate("el => el.checked"):
                raise SystemExit("refused: 'Skip for now' is ticked beside an answer; it is left untouched (brief X4)")
            if a.pre_shot:
                f.scroll_to("#setup-see")
                f.shoot(a.folder, a.pre_shot, a.note or a.pre_shot, {
                    "see_card": ["#setup-see"], "suggestions": ["#see-suggested"], "ticked": ["#see-suggested label.opt:has(input:checked)"],
                    "own_words": ["#see-text"], "build_button": ["button[formaction='/setup/build']"]}, quiet=False)
                a.note = None
        if a.step == "data":
            pg.fill("form[action='/setup/data'] input[name=path]", a.args[0])
            go("form[action='/setup/data'] button[type=submit]")
        elif a.step == "local":
            go("form[action='/setup/storage']:has(input[value=local]) button")
        elif a.step == "say":
            pg.fill("form[action='/setup/say'] textarea[name=text]", a.args[0])
            go("form[action='/setup/say'] button[type=submit]")
        elif a.step == "correct":
            frm = f"form[action='/setup/correct']:has(input[name=key][value='{a.args[0]}'])"
            pg.locator(f"details.ask:has({frm}) > summary").first.evaluate("el => el.click()")   # "Correct"
            pg.locator(frm).first.locator("textarea, input[name=text]").first.fill(a.args[1])
            go(frm + " button[type=submit]")
        elif a.step in ("confirm", "decide", "build", "go", "table"):
            go({"confirm": "form[action='/setup/confirm'] button[type=submit]",
                "decide": "form[action='/setup/decide'] button[type=submit]",
                "table": "form[action='/setup/table'] button[type=submit]",
                "build": "button[formaction='/setup/build']",
                "go": f"form[action='/setup/go']:has(input[value='{a.args[0] if a.args else ''}']) button"}[a.step])
        if a.step != "look":
            pg.wait_for_load_state("load", timeout=600_000)
        if a.wait_for:
            pg.wait_for_selector(a.wait_for, timeout=a.timeout * 1000)
        if a.wait_text:
            pg.wait_for_function("t => document.body.innerText.includes(t)", arg=a.wait_text, timeout=a.timeout * 1000)
        f.settle()
        print(f"step {a.step} done in {time.monotonic() - t0:.1f} s at {now()}; page {pg.url}", flush=True)
        if a.text:
            print(pg.locator("main").inner_text()[:a.text], flush=True)
        if a.shot:
            spec = {"steps": [".steps", "nav.steps"], "conversation": ["section.card.chat"], "sources": ["#setup-data"],
                    "storage": ["#setup-storage"], "understood": ["#setup-understood"], "plan": ["#setup-plan"],
                    "card_late": ["section.card|When should I call"], "card_twice": ["section.card|If the same record"],
                    "card_new_column": ["section.card|If a new column"], "card_alerts": ["section.card|Real-world problems"],
                    "card_reach": ["section.card|How should I reach you"], "first_source": ["#setup-understood h3", "#setup-understood .row"],
                    "headline": ["main h1"], "cards": ["main .decide", "main form[action='/setup/decide']"],
                    "build_button": ["form[action='/setup/build'] button"], "progress": [".build", "main .prog"]}
            if a.scroll:
                f.scroll_to(a.scroll)
            f.shoot(a.folder, a.shot, a.note or a.shot, spec)
            if a.full:
                pg.evaluate("window.scrollTo(0, 0)")
                f.shoot(a.folder, a.shot, a.note or a.shot, spec, full=True)
        f.close()
    return 0


# ---------------------------------------------------------------- brief F2: switcher, Grafana, a dashboard request

def cmd_switcher(a) -> int:
    path, eng, full, spec, note = SHOTS[a.name] if a.name in SHOTS else ("/", False, False, {}, "The workspace switcher open")
    with sync_playwright() as p:
        f = Film(p, a.base, False)
        f.go(path)
        f.page.locator("aside.side button.ws").first.evaluate("el => el.click()")     # as a person opens it
        f.page.wait_for_selector("aside.side.open .pop", state="visible", timeout=10_000)
        f.page.wait_for_timeout(500)
        f.shoot(a.folder, a.name, note, {**spec, "workspace_list": ["aside.side .pop"],
                                         "first_workspace": ["aside.side .pop a", "aside.side .pop button"]}, quiet=False)
        f.close()
    return 0


GRAFANA_BOX_JS = """() => { const out = {};
  const put = (label, el) => { if (!el) return; const r = el.getBoundingClientRect(); if (!r.width || !r.height) return;
    out[label] = {x: Math.round(r.left), y: Math.round(r.top), w: Math.round(r.width), h: Math.round(r.height),
                  doc_y: Math.round(r.top + scrollY), sel: label} };
  const slug = s => (s || '').trim().split('\\n')[0].toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_|_$/g, '').slice(0, 50);
  put('title', document.querySelector('[data-testid="data-testid Dashboard navigation"] li:last-child, h1'));
  let i = 0;
  let panels = document.querySelectorAll('.react-grid-item'); if (!panels.length) panels = document.querySelectorAll('[data-viz-panel-key]');
  for (const el of panels) {
    const h = el.querySelector('h2, [data-testid*="Panel header"]');
    put('panel_' + (++i) + '_' + slug(h ? h.innerText : el.innerText), el) }
  put('time_range', document.querySelector('[data-testid*="TimePicker Open Button"]'));
  put('open_in_datautonomic', [...document.querySelectorAll('a')].find(x => (x.innerText || '').includes('Open in datAutonomic')));
  for (const el of document.querySelectorAll('a[href^="/d/"], a[href*="3000/d/"]')) put('dashboard_link_' + slug(el.innerText), el);
  put('folder_heading', document.querySelector('main h1, h1'));
  return out }"""


def cmd_grafana(a) -> int:
    with sync_playwright() as p:
        f = Film(p, a.base, False)
        f.ws = workspace_name(a.base)
        f.page.goto(GRAFANA + a.path, wait_until="load", timeout=120_000)
        f.settle()
        if "/d/" in a.path:                                             # every panel drawn, no loading bar left
            f.page.wait_for_selector("[data-viz-panel-key], .react-grid-item", timeout=60_000)
            f.page.wait_for_function("""() => !document.querySelector('[aria-label="Panel loading bar"]')
                                        && [...document.querySelectorAll('[data-viz-panel-key], .react-grid-item')]
                                           .filter(p => p.getBoundingClientRect().top < innerHeight)
                                           .every(p => p.querySelector('canvas, svg, [role=table], [role=grid], [class*=BigValue]'))""",
                                     timeout=90_000)
            f.page.wait_for_timeout(3000)
        def grab(full: bool) -> None:
            boxes = {}
            for label, b in f.page.evaluate(GRAFANA_BOX_JS).items():
                if full:
                    boxes[label] = {"x": b["x"], "y": b["doc_y"], "w": b["w"], "h": b["h"], "sel": b["sel"]}
                elif b["y"] + b["h"] > 0 and b["y"] < VIEW["height"]:
                    boxes[label] = {k: b[k] for k in ("x", "y", "w", "h", "sel")}
            e = f.shoot(a.folder, a.name, a.note or a.name, {}, full=full, common=False, extra={"view": "grafana"})
            e["boxes"] = boxes
            record(e)
        grab(False)
        if a.full:
            # Grafana scrolls inside its own page; a full shot is the page made as tall as its content
            h = f.page.evaluate("""() => { const s = document.querySelector('#page-scrollbar, [data-testid="data-testid scrollbar view"], .scrollbar-view, main');
                                           return Math.max(document.documentElement.scrollHeight, s ? s.scrollHeight + 120 : 0) }""")
            f.page.set_viewport_size({"width": VIEW["width"], "height": int(min(h, 8000))})
            f.page.wait_for_timeout(4000)
            grab(True)
            f.page.set_viewport_size(VIEW)
        f.close()
    return 0


def _dash_state(base: str) -> dict:
    def get(path: str) -> str:
        req = urllib.request.Request(base + path, headers={"Cookie": "pa_engineer=0"})
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.read().decode("utf-8", "replace")
    lst = get("/dashboards")
    return {"busy": "A dashboard is being drafted now" in get("/dashboards/ask"),
            "review": re.findall(r'href="/dashboards/([a-z0-9-]+)">Review', lst)}


CHART_JS = """(kinds) => { for (const c of document.querySelectorAll('section.chartdef')) {
    const chip = c.querySelector('.hd .chip'); if (!chip || !kinds.includes(chip.innerText.trim())) continue;
    window.scrollTo(0, c.getBoundingClientRect().top + scrollY - 110);
    const out = {}; const put = (l, el) => { if (!el) return; const r = el.getBoundingClientRect();
      out[l] = {x: Math.round(r.left), y: Math.round(r.top), w: Math.round(r.width), h: Math.round(r.height), sel: l} };
    put('chart', c); put('chart_title', c.querySelector('h2')); put('chart_kind', chip); put('sentence', c.querySelector('.bd > p'));
    put('checks', c.querySelector('ul.ticks')); put('first_rows', c.querySelector('table'));
    return {title: c.querySelector('h2').innerText, kind: chip.innerText, boxes: out} }
  return null }"""


def cmd_dash_ask(a) -> int:
    spec = {"ask_card": ["#ask-card"], "question_box": ["#dash-q"], "suggestions": ["#suggested"],
            "first_suggestion": ["#suggested .qs a"], "draft_button": ["#ask button[type=submit]"], "cancel_button": ["#ask a.btn"]}
    before = set(_dash_state(a.base)["review"])
    with sync_playwright() as p:
        f = Film(p, a.base, False)
        f.go("/dashboards/ask", "#suggested")
        f.shoot(a.folder, "D03_ask_empty", "Dashboards, Ask for a dashboard, with the questions drawn from the tables", spec)
        f.page.fill("#dash-q", a.question)
        f.shoot(a.folder, "D04_ask_typed", f'The question typed, not sent: "{a.question}"', spec, quiet=False)
        sent = now()
        t0 = time.monotonic()
        with f.page.expect_navigation(timeout=120_000):
            f.page.locator("#ask button[type=submit]").first.evaluate("el => el.click()")
        f.settle()
        fact("D_sent_at", sent)
        print("sent at", sent, "now at", f.page.url, flush=True)
        f.shoot(a.folder, "D05_ask_working", "Just after sending: the dashboard is being drafted", {
            "flash": [".flash", "main .note", ".toast"], "dashboards": ["#dashboards"], "drafting": ["main .note"]})
        did, busy_seen = None, True
        while time.monotonic() - t0 < a.timeout:
            s = _dash_state(a.base)
            new = [x for x in s["review"] if x not in before]
            if new:
                did = new[0]
                break
            if not s["busy"] and time.monotonic() - t0 > 20:
                busy_seen = False
                break
            time.sleep(3)
        secs = round(time.monotonic() - t0, 1)
        if not did:
            fact("D_draft", {"seconds": secs, "outcome": "no draft" if not busy_seen else "timeout"})
            f.go("/dashboards")
            f.shoot(a.folder, "D06_draft_top", "No draft came: what the Dashboards page shows", {"dashboards": ["#dashboards"]})
            f.close()
            print(json.dumps({"draft": None, "seconds": secs}))
            return 2
        fact("D_seconds_send_to_draft", secs)
        fact("D_draft_ready_at", now())
        fact("D_draft_id", did)
        f.go(f"/dashboards/{did}")
        n_charts = f.page.locator("section.chartdef").count()
        kinds = [c.inner_text().strip() for c in f.page.locator("section.chartdef .hd .chip").all()]
        n_drop = f.page.locator("#dropped .row").count()
        fact("D_draft_charts", {"shown": n_charts, "kinds": kinds, "left_out": n_drop})
        dspec = {"summary": ["#decide"], "accept_button": ["#decide button.btn.primary"], "discard_button": ["#decide button.btn.ghost"],
                 "first_chart": ["section.chartdef"], "charts": ["#charts"], "left_out": ["#dropped"]}
        f.shoot(a.folder, "D06_draft_top", f"The draft's review page, top, Accept and Discard on screen (not pressed); "
                f"{n_charts} charts, {n_drop} left out; {secs} s from sending", dspec, extra={"seconds_from_send": secs})
        got = f.page.evaluate(CHART_JS, ["Bars", "A line over time"])
        if got:
            f.page.wait_for_timeout(500)
            got = f.page.evaluate(CHART_JS, ["Bars", "A line over time"])
            e = f.shoot(a.folder, "D07_draft_chart", f"The draft scrolled to the chart \u201c{got['title']}\u201d ({got['kind']}) "
                        "with its checks and first rows", {})
            e["boxes"].update(got["boxes"])
            record(e)
        else:
            print("no grouped chart (bars or line) in the draft: D07 not taken", flush=True)
        f.page.evaluate("window.scrollTo(0, 0)")
        f.shoot(a.folder, "D06_draft_full", "The draft's review page, the whole of it", dspec, full=True, file="D06_draft_full.png")
        f.close()
    print(json.dumps({"draft": did, "seconds": secs, "charts": n_charts, "kinds": kinds, "left_out": n_drop}))
    return 0



def cmd_dash_accept(a) -> int:
    """Press Accept on a draft, as a person does: only in a workspace kept on this computer (a scratch one)."""
    req = urllib.request.Request(a.base + "/settings?s=storage", headers={"Cookie": "pa_engineer=0"})
    with urllib.request.urlopen(req, timeout=60) as r:
        page = r.read().decode("utf-8", "replace")
    if re.search(r"BigQuery</[^>]+>\s*<[^>]*>\s*<span[^>]*>\s*<span[^>]*></span>\s*In use", page) or "BigQuery · " in workspace_sub(a.base):
        print("refused: this workspace keeps its tables in BigQuery; Accept is pressed only in a local scratch workspace")
        return 2
    with sync_playwright() as p:
        f = Film(p, a.base, False)
        f.go(f"/dashboards/{a.id}", "#decide")
        t0 = time.monotonic()
        with f.page.expect_navigation(timeout=300_000):
            f.page.locator(f"form[action='/dashboards/{a.id}/accept'] button").first.evaluate("el => el.click()")
        f.settle()
        print(f"accepted in {time.monotonic() - t0:.1f} s at {now()}; page {f.page.url}", flush=True)
        print(f.page.locator("main").inner_text()[:400], flush=True)
        f.close()
    return 0


def workspace_sub(base: str) -> str:
    with urllib.request.urlopen(base + "/", timeout=30) as r:
        m = re.search(r'<div class="sub">([^<]+)</div>', r.read().decode("utf-8", "replace"))
    return m.group(1) if m else ""

def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--base", default=BASE)
    ap.add_argument("--folder", default="P1")
    ap.add_argument("--out", help="where the shots go (default evaluation/film2)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("shot")
    s.add_argument("name")
    s.add_argument("--path")
    s.add_argument("--engineer", action="store_true")
    s.add_argument("--full", action="store_true")
    s.add_argument("--scroll")
    s.add_argument("--wait-for")
    s.add_argument("--note")
    s.add_argument("--box", action="append", help="label=css selector")
    s.add_argument("--open", action="append", help="open the <details> matching this selector first")
    s.add_argument("--press", action="append", help="click this (a fold's summary) first, as a person would")
    s.add_argument("--offset", type=int, default=104)
    s.add_argument("--scroll-js", help="scroll by this script instead")
    s.add_argument("--full-only", action="store_true", help="NAME.png is the full page")
    s = sub.add_parser("switcher")
    s.add_argument("name")
    s = sub.add_parser("grafana")
    s.add_argument("name")
    s.add_argument("--path", required=True)
    s.add_argument("--full", action="store_true")
    s.add_argument("--note", default="")
    s = sub.add_parser("dash-accept")
    s.add_argument("id")
    s = sub.add_parser("dash-ask")
    s.add_argument("--question", required=True)
    s.add_argument("--timeout", type=int, default=900)
    s = sub.add_parser("probe")
    s.add_argument("path")
    s.add_argument("--engineer", action="store_true")
    s = sub.add_parser("airflow")
    s.add_argument("name")
    s.add_argument("--workspace", default=str(Path.cwd()))
    s = sub.add_parser("wait-home")
    s.add_argument("state", choices=["finding", "healthy", "waiting", "listed"])
    s.add_argument("--since")
    s.add_argument("--timeout", type=int, default=900)
    s.add_argument("--every", type=float, default=3)
    s = sub.add_parser("wait-proposal")
    s.add_argument("--timeout", type=int, default=900)
    s.add_argument("--every", type=float, default=10)
    sub.add_parser("ask")
    s = sub.add_parser("reject")
    s.add_argument("review")
    s.add_argument("--reason", required=True)
    s.add_argument("--submit", action="store_true")
    s = sub.add_parser("setup")
    s.add_argument("step")
    s.add_argument("args", nargs="*")
    s.add_argument("--shot")
    s.add_argument("--note")
    s.add_argument("--full", action="store_true")
    s.add_argument("--scroll")
    s.add_argument("--wait-for")
    s.add_argument("--wait-text")
    s.add_argument("--timeout", type=int, default=600)
    s.add_argument("--text", type=int, default=0, help="print this many characters of the page after the step")
    s.add_argument("--tick", action="append", help="tick the suggested question that has this text")
    s.add_argument("--see", help="type this into 'In your own words'")
    s.add_argument("--pre-shot", help="shoot the 'What do you want to see' card, filled in, before the step's press")
    s = sub.add_parser("fact")
    s.add_argument("key")
    s.add_argument("value")
    a = ap.parse_args(argv)
    a.base = a.base.rstrip("/")
    global OUT
    if a.out:
        OUT = Path(a.out).expanduser().resolve()
    OUT.mkdir(parents=True, exist_ok=True)
    if a.cmd == "fact":
        try:
            v = json.loads(a.value)
        except ValueError:
            v = a.value
        fact(a.key, v)
        return 0
    return {"shot": cmd_shot, "probe": cmd_probe, "airflow": cmd_airflow, "wait-home": cmd_wait_home,
            "wait-proposal": cmd_wait_proposal, "ask": cmd_ask, "reject": cmd_reject, "setup": cmd_setup,
            "switcher": cmd_switcher, "grafana": cmd_grafana, "dash-ask": cmd_dash_ask,
            "dash-accept": cmd_dash_accept}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
