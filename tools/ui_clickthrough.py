"""Press every control of every page, in the Chrome on this computer, and check what each one does
(brief X1, Stage 6: the click-through).

    ../.venv/bin/python tools/ui_clickthrough.py http://localhost:8099 <outdir> [--write] [--pages /a,/b]

On each page, in the everyday view and in the engineer view, it presses:
  links (menu, tabs, chips, rows, crumbs, buttons that are links)   expects a page that answers 2xx/3xx
                                                                     with its content and no error text
  table rows that open something (tr[data-href])                     the same
  "Load more"                                                        more rows, or the button gone
  filters: every option of every select, and a word in the search    the list answers (?part=...) 2xx
  sections that open and close (summary)                             opens, then closes
  the workspace menu, copy buttons                                   the menu opens; "Copied"
  then the first page behind each kind of row (a proposal's review, an incident's evidence, a pipeline, a
  table), the same way
  with --write only: every button that sends a form (approve, close, remove, save, ignore, report,
  seen, set aside ...), once per kind, with any text it needs        the page answers with a message

--write is for the scratch LOCAL workspace only: never on supply_chain (the script refuses when the
workspace menu says BigQuery), so a real workspace's dashboards are never accepted, discarded or
removed. Never pressed, even with --write: asking for a dashboard (a real agent run), switching workspace or adding one
(stops the system; proved by tools/ui_switch.py), starting a generation job or replacing a pipeline
(a 5-15 minute agent run; tests/dashboard/test_generate.py), the setup conversation's buttons (it
rebuilds the workspace). These are also stopped in the browser itself, whatever is clicked.

Layout (brief X2): every start page and every page behind a row, in both views, is loaded with EVERY
value of every filter, range and tab it offers (and, one level further, every value the page so
reached offers), at 1440 and at 390 px, with its rows and sections opened; each must pass
tools/ui_checks.py: no sideways scrolling, nothing cut off, no grid or table wider than its card, no
button whose words wrap, no buttons of one row stacked, no controls drawn over each other, no
blank or unstyled control, no uneven rows. ``--no-layout`` skips it; ``--layout-only`` does only it.

With --workspace, every state a table, file, finding or build of it is in must have a way out (tools/dead_ends.py).

Every press must answer within 3 s. A link already pressed on an earlier page is not pressed again
(the same address); it is counted. Writes <outdir>/clickthrough.json and prints a summary.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

from playwright.sync_api import sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ui_checks import LAYOUT_JS, faults  # noqa: E402

LIMIT_MS = 3000
# the pages behind rows that the layout sweep loads too (found on the workspace at run time)
DETAIL_STARTS: list = []
START = {False: ["/", "/data", "/data?tab=sources", "/health", "/health/ingestion", "/health/storage", "/health/quality",
                 "/health/querying", "/activity", "/activity?tab=business", "/governance", "/governance?tab=business",
                 "/governance?tab=record", "/governance?tab=guarantees", "/settings", "/settings?s=storage",
                 "/settings?s=notifications", "/settings?s=people", "/settings?s=visualization", "/workspaces/add",
                 "/dashboards", "/dashboards/ask"],
         True: ["/overview", "/pipelines", "/incidents", "/incidents?tab=resolved", "/incidents?tab=handled",
                "/proposals", "/proposals?tab=history", "/health", "/rules", "/rules?tab=business", "/rules?tab=audit",
                "/system", "/system?tab=service", "/system?tab=evaluation", "/system?tab=storage", "/dashboards",
                "/dashboards?tab=service", "/dashboards/ask", "/new"]}
NEVER_POST = re.compile(r"^/(switch|workspaces/add|generate|setup|jobs/.*/cancel|engineer-view|pipeline/[^/]+/replace"
                        r"|assistant/|dashboards/ask|dashboards/[^/]+/change)")   # a question, a dashboard request
                                                                  # or a change of one starts a real agent run
# brief X3: on a real workspace (BigQuery: read-only) a dashboard is never accepted, discarded or removed;
# the read-only run sends no form at all, and --write refuses such a workspace
BAD_TEXT = ("could not be rendered", "Traceback", "Internal Server Error")

TAG_JS = r"""() => {
  const out = [];
  let n = 0;
  function vis(el){ const r = el.getBoundingClientRect(); return r.width > 0 && r.height > 0 }
  function add(el, kind, extra){ el.setAttribute('data-ct', String(n)); out.push(Object.assign({n: n++, kind, text: (el.innerText || el.value || el.getAttribute('aria-label') || '').trim().slice(0, 60)}, extra || {})) }
  for (const el of document.querySelectorAll('a[href]')) {
    if (el.id === 'ask-open') { add(el, 'assistant', {visible: vis(el)}); continue }    // opens the panel, no page
    if (el.closest('#asst')) continue;                                                  // the panel's own: its check
    const h = el.getAttribute('href');
    if (!h || h.startsWith('#') || h.startsWith('http') || h.startsWith('mailto:') || h.startsWith('/static/')) continue;
    if (el.hasAttribute('data-more')) { if (vis(el)) add(el, 'loadmore', {href: h}); continue }
    if (el.hasAttribute('data-pane-tab')) { add(el, 'pane-tab', {href: h}); continue }
    const kind = el.closest('.tabs') ? 'tab' : el.closest('.seg') ? 'seg' : el.classList.contains('chip') ? 'chip'
               : el.classList.contains('row') ? 'row' : el.closest('.nav') ? 'menu-link' : el.closest('.crumb') ? 'crumb'
               : el.classList.contains('btn') ? 'link-button' : 'link';
    add(el, kind, {href: h, visible: vis(el)});
  }
  for (const el of document.querySelectorAll('tr[data-href]')) add(el, 'table-row', {href: el.getAttribute('data-href'), visible: vis(el)});
  for (const el of document.querySelectorAll('summary')) add(el, 'opens', {visible: vis(el)});
  for (const el of document.querySelectorAll('[data-switch]')) add(el, 'menu', {visible: vis(el)});
  for (const el of document.querySelectorAll('[data-copy]')) add(el, 'copy', {visible: vis(el)});
  for (const el of document.querySelectorAll('form[data-filter] select')) add(el, 'filter-select', {name: el.name, options: Array.from(el.options).map(o => o.value)});
  for (const el of document.querySelectorAll('form[data-filter] input[type=search], form[data-filter] input[type=text]')) add(el, 'filter-search', {name: el.name});
  for (const f of document.querySelectorAll('form[method=post], form[method=POST]')) {
    const action = f.getAttribute('action') || '';
    const hidden = {}; for (const i of f.querySelectorAll('input[type=hidden]')) hidden[i.name] = i.value;
    if (f.hasAttribute('data-autosubmit')) { for (const s of f.querySelectorAll('select')) add(s, 'post-select', {action, hidden, name: s.name, options: Array.from(s.options).map(o => o.value), current: s.value}); continue }
    for (const b of f.querySelectorAll('button[type=submit], button:not([type])')) add(b, 'post', {action, hidden});
  }
  return out;
}"""


class Run:
    def __init__(self, base: str, out: Path, write: bool):
        self.base, self.out, self.write = base.rstrip("/"), out, write
        self.pressed, self.failed, self.skipped = [], [], []
        self.seen_href, self.seen_post = set(), set()
        self.same_href = 0
        self.current = ""
        self.details = set()
        self.detail_kinds = set()

    def rec(self, page, ctl, ok, ms, what, eng):
        self.current = ""
        r = {"page": page, "engineer": eng, "kind": ctl["kind"], "text": ctl.get("text", ""), "ms": ms, "ok": ok, "what": what}
        if "href" in ctl:
            r["href"] = ctl["href"]
        self.pressed.append(r)
        if not ok or (ms is not None and ms > LIMIT_MS):
            self.failed.append(r)
            if self.out and getattr(self, "pg", None) is not None:   # what the page looked like then
                try:
                    shot = self.out / f"fail-{len(self.failed):02d}.png"
                    self.pg.screenshot(path=str(shot))
                    r["screenshot"] = shot.name
                except Exception:                                  # noqa: BLE001
                    pass
            print(f"  FAIL {page} [{ctl['kind']}] {ctl.get('text','')!r} {ctl.get('href','')} {ms} ms: {what}", flush=True)

    def open_page(self, pg, path):
        resp = pg.goto(self.base + path, wait_until="load", timeout=60_000)
        return resp.status if resp else None, pg.evaluate(TAG_JS)

    def page_ok(self, pg, status):
        if status is not None and status >= 400:
            return False, f"HTTP {status}"
        body = pg.content()
        for t in BAD_TEXT:
            if t in body:
                return False, f"the page says {t!r}"
        if "<main" not in body and "Switching" not in body:
            return False, "no page content"
        return True, "page shown"

    def nav_press(self, pg, path, ctl, eng):
        """Press something that opens another page."""
        href = ctl["href"]
        key = href.split("#")[0]
        if key in self.seen_href:
            self.same_href += 1
            return
        self.seen_href.add(key)
        m = re.match(r"^/(review|evidence|pipeline|data)/[^/?#]+$", urlparse(key).path)
        if m and not urlparse(key).query and m.group(1) not in self.detail_kinds:
            self.detail_kinds.add(m.group(1))
            self.details.add(key)
        # the page was opened again since it was marked, and may have changed (a remembered filter):
        # the mark is trusted only if it is still on the same address, else the address is looked up
        # the same address and the same words, and never a tab that switches panes in place (Home's
        # Activity card: its "In your business" tab has the same address as the rows under it)
        n = pg.evaluate("""([n, href, text]) => {
            const bare = t => (t || '').replace(/\\s+/g, '').slice(0, 24);   // innerText or textContent: spacing differs
            const want = bare(text);
            const same = e => e && !e.hasAttribute('data-pane-tab')
                && (e.getAttribute('href') === href || e.getAttribute('data-href') === href)
                && (!want || [e.textContent, e.value, e.getAttribute('aria-label')].some(t => bare(t) === want));
            let el = document.querySelector('[data-ct="'+n+'"]');
            if (same(el)) return n;
            el = [...document.querySelectorAll('a[href], tr[data-href]')].find(same);
            if (!el) return null;
            el.setAttribute('data-ct', 'x' + n); return 'x' + n }""", [ctl["n"], href, ctl.get("text") or ""])
        if n is None:
            self.skipped.append({"page": path, "href": href, "why": "no longer on the page when it was reopened"})
            return
        el = pg.locator(f'[data-ct="{n}"]')
        # inside a closed section or the workspace menu: opened first, as a person would (Chrome gives
        # what is inside a closed section a size, so "visible" cannot be told from it)
        pg.evaluate("""n => { const el = document.querySelector('[data-ct="'+n+'"]');
            for (let d = el.closest('details'); d; d = d.parentElement && d.parentElement.closest('details')) d.open = true;
            const pop = el.closest('.pop'); if (pop) document.querySelector('.side').classList.add('open');
            const pane = el.closest('[data-pane][hidden]');           // a pane behind an in-page tab: its tab
            if (pane) { const host = pane.parentElement, i = [...host.querySelectorAll(':scope>[data-pane]')].indexOf(pane);
                        host.querySelectorAll('.tabs a[data-pane-tab]')[i].click() } }""", n)
        self.current = f'{path} [{ctl["kind"]}] {ctl.get("text","")[:40]!r} {href}'
        t0 = time.monotonic()
        try:
            with pg.expect_navigation(wait_until="load", timeout=15_000) as nav:
                el.click(timeout=5_000)
            ms = round((time.monotonic() - t0) * 1000)
            resp = nav.value
            ok, what = self.page_ok(pg, resp.status if resp else None)
        except Exception as ex:                                            # noqa: BLE001
            ms, ok, what = round((time.monotonic() - t0) * 1000), False, f"{type(ex).__name__}: {str(ex)[:120]}"
        self.rec(path, ctl, ok, ms, what, eng)
        self.open_page(pg, path)

    @staticmethod
    def reveal(pg, n):
        """Open the closed sections around a control (not the control's own), as a person does first."""
        pg.evaluate("""n => { const el = document.querySelector('[data-ct="'+n+'"]'); if (!el) return;
            const own = el.tagName === 'SUMMARY' ? el.parentElement : null;
            for (let d = el.closest('details'); d; d = d.parentElement && d.parentElement.closest('details'))
                if (d !== own) d.open = true }""", n)

    def part_wait(self, pg, action):
        t0 = time.monotonic()
        try:
            with pg.expect_response(lambda r: "part=" in r.url, timeout=10_000) as ri:
                action()
            r = ri.value
            ms = round((time.monotonic() - t0) * 1000)
            return (r.status < 400), ms, f"list answered HTTP {r.status}"
        except Exception as ex:                                            # noqa: BLE001
            return False, round((time.monotonic() - t0) * 1000), f"no list answer: {type(ex).__name__}"

    def page(self, pg, path, eng):
        self.pg = pg
        status, ctls = self.open_page(pg, path)
        ok, what = self.page_ok(pg, status)
        print(f'{"E" if eng else " "} {path}: {len(ctls)} controls ({what})', flush=True)
        if not ok:
            self.failed.append({"page": path, "engineer": eng, "kind": "page", "what": what})
            return
        # 1. what stays on the page
        for ctl in ctls:
            k, n = ctl["kind"], ctl["n"]
            el = pg.locator(f'[data-ct="{n}"]')
            self.current = f'{path} [{k}] {ctl.get("text","")[:40]!r} {ctl.get("href","")}'
            try:
                if k in ("opens", "copy", "pane-tab", "filter-select", "filter-search"):
                    self.reveal(pg, n)                       # inside a closed section: opened first
                if k == "opens" and not el.is_visible():
                    # a "Show N more" whose list is already open hides itself: nothing to press
                    self.rec(path, ctl, True, 0, "already open (its button is hidden by design)", eng)
                elif k == "opens":
                    state = 'n => { const d = document.querySelector(\'[data-ct="\'+n+\'"]\').closest("details"); return d ? d.open : null }'
                    before = pg.evaluate(state, n)
                    t0 = time.monotonic()
                    el.click(timeout=5_000)
                    after = pg.evaluate(state, n)
                    ms = round((time.monotonic() - t0) * 1000)
                    if el.is_visible():                         # and back as it was (a "Show N more"
                        el.click(timeout=5_000)                 # hides itself once open: it stays open)
                    self.rec(path, ctl, after is None or after != before, ms,
                             ("opened" if after else "closed") if after != before else "did not open or close", eng)
                elif k == "assistant" and ctl.get("visible"):
                    t0 = time.monotonic()
                    el.click()
                    try:
                        pg.wait_for_selector("#asst-body .sugg a, #asst-body .q", timeout=30_000)
                        opened = pg.evaluate("() => !document.getElementById('asst').hidden")
                    except Exception:                                       # noqa: BLE001
                        opened = False
                    ms = round((time.monotonic() - t0) * 1000)
                    pg.click("#asst-close")
                    closed = pg.evaluate("() => document.getElementById('asst').hidden")
                    self.rec(path, ctl, opened and closed, ms, "the assistant opened and closed" if opened and closed
                             else f"the assistant {'did not open' if not opened else 'did not close'}", eng)
                elif k == "menu" and ctl.get("visible"):
                    t0 = time.monotonic()
                    el.click()
                    opened = pg.evaluate("() => document.querySelector('.side').classList.contains('open')")
                    ms = round((time.monotonic() - t0) * 1000)
                    el.click()
                    self.rec(path, ctl, opened, ms, "menu opened" if opened else "menu did not open", eng)
                elif k == "copy":
                    t0 = time.monotonic()
                    el.click()
                    txt = el.inner_text()
                    self.rec(path, ctl, "Copied" in txt, round((time.monotonic() - t0) * 1000), f"shows {txt!r}", eng)
                elif k == "pane-tab":
                    t0 = time.monotonic()
                    el.click()
                    on = pg.evaluate('n => document.querySelector(\'[data-ct="\'+n+\'"]\').classList.contains("on")', n)
                    self.rec(path, ctl, on, round((time.monotonic() - t0) * 1000), "tab shown" if on else "tab not shown", eng)
                elif k == "filter-select":
                    for v in ctl["options"]:                     # every value (brief X2)
                        ok, ms, what = self.part_wait(pg, lambda v=v: el.select_option(v))
                        self.rec(path, {**ctl, "text": f'{ctl["name"]}={v}'}, ok, ms, what, eng)
                    if ctl["options"]:
                        self.part_wait(pg, lambda: el.select_option(ctl["options"][0]))
                elif k == "filter-search":
                    ok, ms, what = self.part_wait(pg, lambda: el.fill("a"))
                    self.rec(path, {**ctl, "text": f'{ctl["name"]}="a"'}, ok, ms, what, eng)
                    self.part_wait(pg, lambda: el.fill(""))
            except Exception as ex:                                        # noqa: BLE001
                self.rec(path, ctl, False, None, f"{type(ex).__name__}: {str(ex)[:120]}", eng)
        # 2. Load more, until there is no more (at most 5 times)
        for _ in range(5):
            more = pg.locator("a[data-more]:visible").first
            if not more.count():
                break
            box = more.get_attribute("data-more")
            before = pg.evaluate(f"() => {{ const b = document.getElementById({json.dumps(box)}); return b ? b.querySelectorAll('tr,.row,details').length : 0 }}")
            t0 = time.monotonic()
            try:
                more.click()
                pg.wait_for_function(
                    f"""() => {{ const b = document.getElementById({json.dumps(box)});
                        const n = b ? b.querySelectorAll('tr,.row,details').length : 0;
                        return n > {before} || !document.querySelector('a[data-more="'+{json.dumps(box)}+'"]') }}""", timeout=10_000)
                ms = round((time.monotonic() - t0) * 1000)
                after = pg.evaluate(f"() => {{ const b = document.getElementById({json.dumps(box)}); return b ? b.querySelectorAll('tr,.row,details').length : 0 }}")
                self.rec(path, {"kind": "loadmore", "text": "Load more", "href": box}, after > before, ms, f"{before} -> {after} rows", eng)
            except Exception as ex:                                        # noqa: BLE001
                self.rec(path, {"kind": "loadmore", "text": "Load more"}, False, round((time.monotonic() - t0) * 1000),
                         f"{type(ex).__name__}: {str(ex)[:100]}", eng)
                break
        # 3. what opens another page
        _, ctls = self.open_page(pg, path)
        for ctl in ctls:
            if ctl["kind"] in ("link", "tab", "seg", "chip", "row", "menu-link", "crumb", "link-button", "table-row"):
                if urlparse(ctl["href"]).path.startswith(("/static", "/governance/record.csv")):
                    continue
                self.nav_press(pg, path, ctl, eng)
        # 4. buttons that change something (scratch only)
        # one kind of button at a time; the page is marked again after each press, which changes it
        while True:
            _, ctls = self.open_page(pg, path)
            nxt = None
            # approving comes before rejecting: once one is pressed the other is gone
            for ctl in sorted(ctls, key=lambda c: c.get("action") != "/approve"):
                if ctl["kind"] not in ("post", "post-select"):
                    continue
                sig = (ctl["action"], tuple(sorted(k for k in ctl.get("hidden", {}) if k not in ("back",))), ctl.get("name"))
                if sig in self.seen_post:
                    continue
                self.seen_post.add(sig)
                if NEVER_POST.match(ctl["action"]):
                    self.skipped.append({"page": path, "action": ctl["action"], "why": "never pressed (see the top of this script)"})
                elif not self.write:
                    self.skipped.append({"page": path, "action": ctl["action"], "text": ctl.get("text"),
                                         "why": "changes something; pressed only in the scratch workspace"})
                else:
                    nxt = ctl
                    break
            if nxt is None:
                break
            self.post_press(pg, path, nxt, eng)

    def post_press(self, pg, path, ctl, eng):
        n = ctl["n"]
        here = pg.evaluate("""n => { const el = document.querySelector('[data-ct="'+n+'"]'); const f = el && el.closest('form');
            return f ? (f.getAttribute('action') || '') : null }""", n)
        if here != ctl["action"]:                   # the page changed since it was marked: not this button
            self.skipped.append({"page": path, "action": ctl["action"], "why": "the page changed before it was pressed"})
            return
        try:
            pg.evaluate("""n => { const el = document.querySelector('[data-ct="'+n+'"]');
                for (let d = el.closest('details'); d; d = d.parentElement && d.parentElement.closest('details')) d.open = true;
                const f = el.closest('form');
                for (const t of f.querySelectorAll('textarea, input[type=text]')) if (!t.value) t.value = t.name === 'sql' ? 'SELECT 1 AS one' : 'click-through test';
                for (const c of f.querySelectorAll('input[type=checkbox][required]')) c.checked = true;
                for (const s of f.querySelectorAll('select[required]')) if (!s.value && s.options.length > 1) s.selectedIndex = 1; }""", n)
            el = pg.locator(f'[data-ct="{n}"]')
            t0 = time.monotonic()
            # a button may take its time (approving installs the change before it answers): the answer is
            # waited for up to 60 s and timed, the press itself does not wait
            with pg.expect_navigation(wait_until="load", timeout=60_000) as nav:
                if ctl["kind"] == "post-select":
                    other = next((o for o in ctl["options"] if o != ctl.get("current")), None)
                    if other is None:
                        return
                    el.select_option(other)
                else:
                    el.click(timeout=5_000, no_wait_after=True)
            ms = round((time.monotonic() - t0) * 1000)
            resp = nav.value
            ok, what = self.page_ok(pg, resp.status if resp else None)
            msg = pg.locator('.flash, [role=status], .result').first     # a message, or a query's answer
            said = msg.inner_text().strip()[:140] if msg.count() else ""
            if not said and urlparse(pg.url).path.startswith("/jobs/"):   # a job was started: its page shows
                said = "opened the job it started: " + urlparse(pg.url).path
            self.rec(path, {**ctl, "text": f'{ctl["action"]} {ctl.get("text","")}'}, ok and bool(said), ms,
                     f"says: {said}" if said else "no message shown", eng)
            if ctl["kind"] == "post-select" and ctl.get("current") is not None:   # put the rule back as it was
                self.open_page(pg, path)
        except Exception as ex:                                            # noqa: BLE001
            self.rec(path, {**ctl, "text": f'{ctl["action"]} {ctl.get("text","")}'}, False, None, f"{type(ex).__name__}: {str(ex)[:120]}", eng)


VARIANTS_JS = r"""() => {
  const here = location.pathname, out = new Set();
  const skip = k => ['part', 'offset', 'all', 'msg', 'err', 'limit'].includes(k);
  function norm(u){ const x = new URL(u, location.href); for (const k of [...x.searchParams.keys()]) if (skip(k)) x.searchParams.delete(k);
    x.hash = ''; return x.pathname + (x.search || '') }
  for (const a of document.querySelectorAll('main a[href], .top a[href]')) {
    const h = a.getAttribute('href'); if (!h || h.startsWith('#') || h.startsWith('http') || a.hasAttribute('data-more')) continue;
    const u = new URL(h, location.href); if (u.pathname !== here) continue;
    if (a.closest('.tabs, .seg, .chips, .filters, .tiles, .range, .pickers, .ranges, .legend, .pager') || a.classList.contains('chip')
        || a.classList.contains('tile')) out.add(norm(u.href));
  }
  for (const f of document.querySelectorAll('main form[method=get], main form[data-filter], main form:not([method])')) {
    const act = new URL(f.getAttribute('action') || location.href, location.href); if (act.pathname !== here) continue;
    const base = new URLSearchParams(location.search);
    for (const el of f.querySelectorAll('input[type=hidden]')) base.set(el.name, el.value);
    for (const sel of f.querySelectorAll('select[name]')) for (const o of sel.options) {
      const q = new URLSearchParams(base); if (o.value === '') q.delete(sel.name); else q.set(sel.name, o.value);
      out.add(norm(here + '?' + q.toString()));
    }
  }
  return [...out];
}"""

OPEN_JS = """() => { for (const d of document.querySelectorAll('main details.sect, main details.opn, main details.grp')) d.open = true }"""


VIEW_KEYS = {"tab", "s", "show", "range", "preview", "sort", "pick", "pcol"}


def panel_check(pg, width: int) -> str:
    """Open the assistant from "Ask", see its body, check the page with it open, close it: "" when
    all is well, else what is wrong. Only GETs: nothing is asked."""
    pg.click("#ask-open")
    try:
        pg.wait_for_selector("#asst-body .sugg a, #asst-body .q", timeout=30_000)
    except Exception:                                                       # noqa: BLE001
        return "it opened without its suggestions or its thread"
    box = pg.evaluate("() => { const a = document.getElementById('asst'); const r = a.getBoundingClientRect();"
                      " return {hidden: a.hidden, w: r.width, x: r.left, pos: getComputedStyle(a).position,"
                      " sw: document.documentElement.scrollWidth, cw: document.documentElement.clientWidth,"
                      " app: document.querySelector('.app').classList.contains('with-asst')} }")
    want = 420 if width >= 421 else width
    if box["hidden"] or not box["app"] or abs(box["w"] - want) > 2 or box["sw"] > box["cw"] + 1:
        return f"open but wrong: {box}"
    if (width < 1680) != (box["pos"] == "fixed"):
        return f"it should {'float over' if width < 1680 else 'sit beside'} the page: {box['pos']}"
    pg.click("#asst-close")
    if not pg.evaluate("() => document.getElementById('asst').hidden && !document.querySelector('.app.with-asst')"):
        return "it did not close"
    return ""


def layout_sweep(b, base: str, starts: dict, out: Path, run: "Run", max_per_start: int = 400) -> dict:
    """Every page with every value of its filters, ranges and tabs, at both widths, in both views."""
    found, checked, loaded, panels = [], 0, [], []
    for eng in (False, True):
        for width, height in ((1440, 900), (390, 844)):
            ctx = b.new_context(viewport={"width": width, "height": height}, device_scale_factor=1)
            ctx.add_cookies([{"name": "pa_engineer", "value": "1" if eng else "0", "url": base}])
            ctx.route("**/*", lambda route, req: route.abort() if req.method != "GET" else route.continue_())
            pg = ctx.new_page()
            seen: set = set()
            panel_seen: set = set()
            for start in starts[eng]:
                queue, n = [(start, 0)], 0
                while queue and n < max_per_start:
                    path, depth = queue.pop(0)
                    if path in seen:
                        continue
                    seen.add(path)
                    n += 1
                    try:
                        resp = pg.goto(base + path, wait_until="load", timeout=60_000)
                        pg.wait_for_timeout(150)
                        if resp is not None and resp.status >= 400:
                            found.append({"page": path, "engineer": eng, "width": width, "fault": f"HTTP {resp.status}"})
                            continue
                        variants = pg.evaluate(VARIANTS_JS)
                        res = pg.evaluate(LAYOUT_JS, width)
                        pg.evaluate(OPEN_JS)                       # rows and sections open, as a person opens them
                        pg.wait_for_timeout(60)
                        res2 = pg.evaluate(LAYOUT_JS, width)
                        if pg.locator("#replay-pill").count():     # the replay pill explains itself, on screen
                            pg.click("#replay-pill > summary")
                            box = pg.evaluate("() => { const r = document.querySelector('#replay-pill .popbox').getBoundingClientRect();"
                                              " return [r.left, r.right, r.height, document.documentElement.clientWidth] }")
                            if box[2] < 20 or box[0] < 0 or box[1] > box[3] + 1:
                                found.append({"page": path, "engineer": eng, "width": width, "fault": f"replay explanation off screen {box}"})
                            pg.click("#replay-pill > summary")
                    except Exception as ex:                        # noqa: BLE001
                        found.append({"page": path, "engineer": eng, "width": width, "fault": f"{type(ex).__name__}: {str(ex)[:120]}"})
                        continue
                    checked += 1
                    loaded.append([width, "engineer" if eng else "everyday", path])
                    page_key = urlparse(path).path
                    if page_key not in panel_seen and pg.locator("#ask-open").count():   # the assistant, once a page
                        panel_seen.add(page_key)
                        why = panel_check(pg, width)
                        panels.append([width, "engineer" if eng else "everyday", page_key, why or "ok"])
                        if why:
                            found.append({"page": path, "engineer": eng, "width": width, "fault": f"assistant panel: {why}"})
                            print(f"  PANEL {width} {'E' if eng else ' '} {path}: {why}", flush=True)
                    for f in sorted(set(faults(res)) | set(faults(res2))):
                        found.append({"page": path, "engineer": eng, "width": width, "fault": f})
                        print(f"  LAYOUT {width} {'E' if eng else ' '} {path}: {f}", flush=True)
                    # one level: every value of every filter, range and tab of the start page; a second
                    # level only from a page that is another view (a tab, a range, a section): its own values
                    from urllib.parse import parse_qs, urlparse as _up
                    keys = set(parse_qs(_up(path).query)) - set(parse_qs(_up(start).query))
                    if depth == 0 or (depth == 1 and keys & VIEW_KEYS):
                        queue += [(v, depth + 1) for v in variants if v not in seen]
            ctx.close()
            print(f"layout {width} px, {'engineer' if eng else 'everyday'}: {checked} page loads checked so far", flush=True)
    (out / "layout.json").write_text(json.dumps({"checked": checked, "faults": found, "pages": loaded,
                                                 "assistant_panel": panels}, indent=2))
    for f in found:
        run.failed.append({"page": f["page"], "engineer": f["engineer"], "kind": f"layout-{f['width']}", "what": f["fault"]})
    return {"checked": checked, "faults": len(found)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("base")
    ap.add_argument("out", type=Path)
    ap.add_argument("--write", action="store_true", help="also press buttons that change something (scratch only)")
    ap.add_argument("--pages", default="", help="only these start pages (comma list)")
    ap.add_argument("--no-layout", action="store_true", help="skip the layout sweep")
    ap.add_argument("--workspace", help="the workspace's folder: also look for states without a way out (tools/dead_ends.py)")
    ap.add_argument("--layout-only", action="store_true", help="only the layout sweep (read-only)")
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    run = Run(a.base, a.out, a.write)
    t_all = time.monotonic()
    with sync_playwright() as p:
        b = p.chromium.launch(channel="chrome", headless=True)
        layout = None
        if not a.no_layout:
            starts = {e_: (START[e_] if not a.pages else [x for x in a.pages.split(",") if x]) for e_ in (False, True)}
            if not a.pages:                          # and the first page behind each kind of row
                from ui_proof import detail_pages
                DETAIL_STARTS[:] = sorted({d[1] for d in detail_pages(run.base)})
                starts = {e_: v + DETAIL_STARTS for e_, v in starts.items()}
            layout = layout_sweep(b, run.base, starts, a.out, run)
        for eng in ((False, True) if not a.layout_only else ()):
            ctx = b.new_context(viewport={"width": 1440, "height": 900})
            ctx.add_cookies([{"name": "pa_engineer", "value": "1" if eng else "0", "url": run.base}])
            blocked = []

            def guard(route, request, write=a.write):
                # the hard guarantee, whatever is clicked: no switch, no new workspace, no generation, no
                # setup step, ever; and in read-only mode no request that changes anything at all
                path = urlparse(request.url).path
                if request.method != "GET" and (not write or NEVER_POST.match(path)):
                    blocked.append(f"{request.method} {path} (pressing: {run.current})")
                    return route.abort()
                return route.continue_()
            ctx.route("**/*", guard)
            pg = ctx.new_page()
            # a question the page asks before it acts ("Remove …? It leaves Grafana") is answered yes, as the
            # person pressing it would; the guard above still decides what may be sent
            pg.on("dialog", lambda d: d.accept())
            pg.goto(run.base + "/", wait_until="load")
            home_ws = pg.inner_text(".ws .nm") if pg.locator(".ws .nm").count() else ""
            if a.write:
                pg.goto(run.base + "/", wait_until="load")
                sub = pg.inner_text(".ws .sub")
                if "BigQuery" in sub:
                    print("refused: --write is for the scratch LOCAL workspace, and this one keeps its tables in BigQuery")
                    return 2
            pages = START[eng] if not a.pages else [x for x in a.pages.split(",") if x]
            for path in pages + (["DETAILS"] if not a.pages else []):
                if path == "DETAILS":                   # the first page behind each kind of row, with its buttons
                    for d in sorted(run.details):             # the same ones in both views
                        try:
                            run.page(pg, d, eng)
                        except Exception as ex:                            # noqa: BLE001
                            run.failed.append({"page": d, "engineer": eng, "kind": "page", "what": f"{type(ex).__name__}: {str(ex)[:160]}"})
                    continue
                if home_ws and pg.locator(".ws .nm").count() and pg.inner_text(".ws .nm") != home_ws:
                    run.failed.append({"page": path, "kind": "stopped", "what": "the workspace changed under the run"})
                    print("stopped: the workspace changed under the run")
                    break
                try:
                    run.page(pg, path, eng)
                except Exception as ex:                                    # noqa: BLE001
                    run.failed.append({"page": path, "engineer": eng, "kind": "page", "what": f"{type(ex).__name__}: {str(ex)[:160]}"})
                    print(f"  PAGE FAILED {path}: {ex}", flush=True)
            run.skipped += [{"blocked": b, "why": "stopped in the browser (never sent)"} for b in blocked]
            ctx.close()
        b.close()
    dead = None
    if a.workspace:                                 # every state has a way out (brief AC, stage 1)
        import dead_ends as DE
        from pipeline_agent import workspace as W
        from pipeline_agent.dashboard.data import Paths
        states, dead = DE.dead_ends(Paths.from_workspace(W.load(Path(a.workspace))), DE.from_service(a.base))
        print(f"{len(states)} states looked at, {len(dead)} without a way out")
        for s in dead:
            print(f"  DEAD END {s['what']}: {s['name']} at {s['page']}")
    kinds = {}
    for r in run.pressed:
        kinds[r["kind"]] = kinds.get(r["kind"], 0) + 1
    slow = sorted((r for r in run.pressed if r.get("ms")), key=lambda r: -r["ms"])[:10]
    summary = {"pressed": len(run.pressed), "failed": len(run.failed), "by_kind": kinds, "layout": layout,
               "links_to_an_address_already_pressed": run.same_href, "not_pressed": len(run.skipped),
               "minutes": round((time.monotonic() - t_all) / 60, 1), "slowest": slow, "failures": run.failed,
               "write": a.write, "dead_ends": dead}
    (a.out / ("clickthrough-write.json" if a.write else "clickthrough.json")).write_text(
        json.dumps({**summary, "all": run.pressed, "skipped": run.skipped}, indent=2))
    print(json.dumps({k: v for k, v in summary.items() if k not in ("slowest", "failures")}, indent=2))
    print("slowest presses:")
    for r in slow[:5]:
        print(f'  {r["ms"]} ms  {r["page"]} [{r["kind"]}] {r.get("text","")!r} {r.get("href","")}')
    return 0 if not (run.failed or dead) else 1


if __name__ == "__main__":
    sys.exit(main())
