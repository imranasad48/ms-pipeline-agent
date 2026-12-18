"""Screens of the running system for a short product film (brief F1): real states only, in the
Chrome on this computer (channel="chrome"), 1440 x 810 at device scale 2 (PNG 2880 x 1620).

    ../.venv/bin/python tools/film_capture.py <command> ...

    shot NAME [--path P] [--full] [--scroll SEL] ...   one shot of a page (GET only); NAME from SHOTS or free
    probe PATH [--engineer]                            what is on a page, with positions (to choose boxes)
    airflow NAME                                       Airflow's list of DAGs, signed in
    wait-home (finding|healthy|waiting) [--since T]    poll Home until it shows that state; prints the seconds
    wait-proposal [--timeout S]                        poll Proposals until one is awaiting approval
    ask                                                the assistant sequence A30-A36, in one tab
    reject REVIEW_PATH --reason TEXT                   A40: the reject box filled in (shot), then submitted
    setup STEP ...                                     one step of the setup conversation, as a person does it
    fact KEY VALUE                                     a measured value into facts.json

Every shot is written to <out>/<A|B>/<file>.png and recorded in <out>/shots.json (file, workspace,
view, url, real clock time, note, boxes: label -> position and size in CSS pixels in the shot). The
only presses this tool makes are the ones a command names: "ask" sends questions and presses Confirm
on the card that opens New pipeline (never Generate); "reject" rejects one proposal; "setup" answers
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

OUT = Path.home() / "Desktop/IBA/5th_Semester/MS_Project/evaluation/film"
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

    def boxes(self, spec: dict, full: bool = False) -> dict:
        out = {}
        for label, sels in spec.items():
            b = self.page.evaluate(BOX_JS, sels)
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
              extra: dict | None = None) -> dict:
        if quiet:
            self.page.evaluate(QUIET_JS)
        self.page.mouse.move(VIEW["width"] - 2, VIEW["height"] - 2)         # nothing under the pointer is hovered
        (OUT / folder).mkdir(parents=True, exist_ok=True)
        file = f"{name}_full.png" if full else f"{name}.png"
        taken = now()
        self.page.screenshot(path=str(OUT / folder / file), full_page=full)
        e = {"file": f"{folder}/{file}", "workspace": self.ws, "view": "engineer" if self.engineer else "everyday",
             "url": self.page.url, "taken_at": taken, "note": note + (" (full page)" if full else ""),
             "boxes": self.boxes(spec, full=full), "boxes_in": "CSS px of the full page" if full else "CSS px of the viewport"}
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
    with sync_playwright() as p:
        f = Film(p, a.base, eng)
        f.go(path, a.wait_for)
        for sel in a.open or []:                                        # a disclosure a person opens
            f.page.evaluate("s => { for (const d of document.querySelectorAll(s)) d.open = true }", sel)
            f.page.wait_for_timeout(300)
        if a.scroll:
            f.scroll_to(a.scroll)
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
              "waiting": bool(s["review"])}[a.state]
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
Q2 = "What would this fix change, and how do you know it is safe?"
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
        (OUT / "A" / "assistant_run.json").write_text(json.dumps(log, indent=1, ensure_ascii=False))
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
        (OUT / "A" / "assistant_run.json").write_text(json.dumps(log, indent=1, ensure_ascii=False))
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


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--base", default=BASE)
    ap.add_argument("--folder", default="A")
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
    s = sub.add_parser("probe")
    s.add_argument("path")
    s.add_argument("--engineer", action="store_true")
    s = sub.add_parser("airflow")
    s.add_argument("name")
    s.add_argument("--workspace", default=str(Path.cwd()))
    s = sub.add_parser("wait-home")
    s.add_argument("state", choices=["finding", "healthy", "waiting"])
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
    s = sub.add_parser("fact")
    s.add_argument("key")
    s.add_argument("value")
    a = ap.parse_args(argv)
    a.base = a.base.rstrip("/")
    OUT.mkdir(parents=True, exist_ok=True)
    if a.cmd == "fact":
        try:
            v = json.loads(a.value)
        except ValueError:
            v = a.value
        fact(a.key, v)
        return 0
    return {"shot": cmd_shot, "probe": cmd_probe, "airflow": cmd_airflow, "wait-home": cmd_wait_home,
            "wait-proposal": cmd_wait_proposal, "ask": cmd_ask, "reject": cmd_reject, "setup": cmd_setup}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
