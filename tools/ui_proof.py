"""Every page of the dashboard, as Chrome shows it (brief X1, Stage 6): screenshots at 1440 and 390 px
beside the reference, pages that scroll sideways, text that is cut off, tables wider than their
box, and how long each page takes to load.

    ../.venv/bin/python tools/ui_proof.py http://localhost:8099 <outdir> [--refs <design>/screens] [--only a,b]

Reads only (GET). Uses the Chrome installed on this computer (channel="chrome"). Writes
<outdir>/<name>-1440.png and -390.png (named like the reference screens), the reference beside
each as <name>-1440.ref.jpg, proof.json, and index.html that shows each pair side by side.
"""
from __future__ import annotations

import argparse
import json
import re
import shutil
import statistics
import sys
import time
import urllib.request
from pathlib import Path

from playwright.sync_api import sync_playwright

# (name, address, engineer view, the reference screen it is compared with or "")
FIXED = [
    ("home", "/", False, "home"), ("home-switcher", "/", False, "home-switcher"),
    ("data", "/data", False, "data"), ("data-sources", "/data?tab=sources", False, ""),
    ("health", "/health", False, "health"), ("health-ingestion", "/health/ingestion", False, ""),
    ("health-storage", "/health/storage", False, ""), ("health-quality", "/health/quality", False, ""),
    ("health-querying", "/health/querying", False, ""),
    ("activity", "/activity", False, "activity"), ("activity-business", "/activity?tab=business", False, ""),
    ("governance", "/governance", False, "governance"), ("governance-business", "/governance?tab=business", False, ""),
    ("governance-record", "/governance?tab=record", False, ""), ("governance-guarantees", "/governance?tab=guarantees", False, ""),
    ("settings", "/settings", False, "settings"), ("settings-storage", "/settings?s=storage", False, ""),
    ("settings-notifications", "/settings?s=notifications", False, ""), ("settings-people", "/settings?s=people", False, ""),
    ("settings-visualization", "/settings?s=visualization", False, ""),
    ("workspaces-add", "/workspaces/add", False, ""),
    ("e-overview", "/overview", True, "e-overview"), ("e-pipelines", "/pipelines", True, "e-pipelines"),
    ("e-incidents", "/incidents", True, "e-incidents"), ("e-incidents-resolved", "/incidents?tab=resolved", True, ""),
    ("e-incidents-handled", "/incidents?tab=handled", True, ""),
    ("e-proposals", "/proposals?tab=history", True, "e-proposals"), ("e-proposals-awaiting", "/proposals", True, ""),
    ("e-health", "/health", True, "e-health"), ("e-rules", "/rules", True, "e-rules"),
    ("e-rules-business", "/rules?tab=business", True, ""), ("e-rules-audit", "/rules?tab=audit", True, ""),
    ("e-system", "/system", True, "e-system"), ("e-system-service", "/system?tab=service", True, ""),
    ("e-system-evaluation", "/system?tab=evaluation", True, ""), ("e-system-storage", "/system?tab=storage", True, ""),
    ("e-new-pipeline", "/new", True, "e-new-pipeline"),
    # brief X2: the pages and parts it added
    ("data-relate-picked", "/data?pick=t:stock_counts#relate", False, ""),
    ("data-detail-preview", "/data/stock_counts?preview=1#preview", False, ""),
    ("assistant", "/assistant?back=/data", False, ""), ("e-assistant", "/assistant?back=/incidents", True, ""),
    ("e-pipelines-sorted", "/pipelines?sort=-rows", True, ""), ("e-health-ingestion", "/health/ingestion", True, ""),
    ("e-rules-business-alerts", "/rules?tab=business&s=alerts", True, ""),
    ("e-rules-business-changes", "/rules?tab=business&s=changes", True, ""),
    ("e-rules-audit-provenance", "/rules?tab=audit&s=provenance", True, ""),
    ("e-rules-audit-guarantees", "/rules?tab=audit&s=guarantees", True, ""),
    ("e-rules-audit-trail", "/rules?tab=audit&s=trail", True, ""),
    # brief X3: dashboards
    ("dashboards", "/dashboards", False, ""), ("dashboards-ask", "/dashboards/ask", False, ""),
    # brief X4: Dashboards in the engineer view (System › Dashboards moved to its Service tab)
    ("e-dashboards", "/dashboards", True, ""), ("e-dashboards-service", "/dashboards?tab=service", True, ""),
    ("e-dashboards-ask", "/dashboards/ask", True, ""),
]

CHECK_JS = r"""() => {
  const vw = document.documentElement.clientWidth;
  const out = {sideways: Math.max(0, document.documentElement.scrollWidth - vw), cut: [], wide_tables: [], off_screen: []};
  const seen = new Set();
  function where(el){ let s = el.tagName.toLowerCase(); if (el.className && typeof el.className === 'string') s += '.' + el.className.trim().split(/\s+/).slice(0,2).join('.'); return s }
  function visible(el){ const r = el.getBoundingClientRect(); return r.width > 0 && r.height > 0 && getComputedStyle(el).visibility !== 'hidden' }
  function inScroller(el){ for (let p = el.parentElement; p; p = p.parentElement){ const o = getComputedStyle(p).overflowX; if (o === 'auto' || o === 'scroll') return true } return false }
  for (const el of document.querySelectorAll('main *, .side *, .top *')) {
    if (!visible(el) || el.closest('details:not([open]) > :not(summary)')) continue;
    const cs = getComputedStyle(el);
    const text = (el.innerText || '').trim();
    if (text && (cs.textOverflow === 'ellipsis' || cs.overflowX === 'hidden' || cs.overflow === 'hidden')
        && el.scrollWidth > el.clientWidth + 1 && !['svg','canvas','i'].includes(el.tagName.toLowerCase())) {
      const k = where(el) + text.slice(0, 40); if (!seen.has(k)) { seen.add(k); out.cut.push({el: where(el), text: text.slice(0, 80), over: el.scrollWidth - el.clientWidth}) }
    }
    if (el.tagName === 'TABLE' && el.parentElement && el.scrollWidth > el.parentElement.clientWidth + 1)
      out.wide_tables.push({el: where(el.parentElement), over: el.scrollWidth - el.parentElement.clientWidth});
    const r = el.getBoundingClientRect();
    if (r.right > vw + 1 && !inScroller(el) && text && el.children.length === 0)
      out.off_screen.push({el: where(el), text: text.slice(0, 60), right: Math.round(r.right)});
  }
  out.off_screen = out.off_screen.slice(0, 10);
  return out;
}"""

NAV_JS = "() => { const n = performance.getEntriesByType('navigation')[0]; return n ? {ttfb: n.responseStart - n.requestStart, dom: n.domContentLoadedEventEnd, load: n.loadEventEnd} : null }"


def detail_pages(base: str) -> list:
    """The pages a list opens: the first table, source, evidence, review, pipeline, job and proposal found."""
    def get(path, eng=False):
        req = urllib.request.Request(base + path, headers={"Cookie": f"pa_engineer={'1' if eng else '0'}"})
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.read().decode("utf-8", "replace")
    out = []
    pick = [("data-detail", "/data", r'href="(/data/(?!in/)[a-z][^"?]*)"', False, "data-detail"),
            ("data-source-detail", "/data?tab=sources", r'href="(/data/in/[^"?]+)"', False, ""),
            ("evidence", "/activity", r'href="(/evidence/[^"?]+)"', False, ""),
            ("review", "/proposals?tab=history", r'href="(/review/[^"?]+)"', True, ""),
            ("e-pipeline-detail", "/pipelines", r'href="(/pipeline/[^"?]+)"', True, ""),
            ("e-evidence", "/incidents?tab=resolved", r'href="(/evidence/[^"?]+)"', True, ""),
            ("e-review", "/proposals?tab=history", r'href="(/review/[^"?]+)"', True, ""),
            ("dashboard-detail", "/dashboards", r'href="(/dashboards/(?!ask)[a-z0-9-]+)"', False, ""),
            # brief X4: a draft's Change box, and a dashboard in the engineer view
            ("dashboard-change", "/dashboards", r'href="(/dashboards/(?!ask)[a-z0-9-]+)">Review<', False, ""),
            ("e-dashboard-detail", "/dashboards", r'href="(/dashboards/(?!ask)[a-z0-9-]+)"', True, "")]
    for name, src, rx, eng, ref in pick:
        try:
            m = re.search(rx, get(src, eng))
        except Exception:                                                    # noqa: BLE001
            m = None
        if m:
            path = m.group(1).replace("&amp;", "&")
            out.append((name, path + ("?change=1" if name == "dashboard-change" else ""), eng, ref))
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("base")
    ap.add_argument("out", type=Path)
    ap.add_argument("--refs", type=Path)
    ap.add_argument("--only", default="")
    ap.add_argument("--loads", type=int, default=3, help="loads per page for its time (the first is the screenshot's)")
    a = ap.parse_args()
    base = a.base.rstrip("/")
    a.out.mkdir(parents=True, exist_ok=True)
    pages = FIXED + detail_pages(base)
    if a.only:
        keep = set(a.only.split(","))
        pages = [p for p in pages if p[0] in keep]
    results = []
    with sync_playwright() as p:
        b = p.chromium.launch(channel="chrome", headless=True)
        for width, height in ((1440, 900), (390, 844)):
            for eng in (False, True):
                ctx = b.new_context(viewport={"width": width, "height": height}, device_scale_factor=1)
                ctx.add_cookies([{"name": "pa_engineer", "value": "1" if eng else "0", "url": base}])
                pg = ctx.new_page()
                for name, path, e_, ref in pages:
                    if e_ != eng:
                        continue
                    rec = {"name": name, "path": path, "engineer": eng, "width": width, "ref": ref}
                    times = []
                    try:
                        for i in range(a.loads if width == 1440 else 1):
                            t0 = time.monotonic()
                            resp = pg.goto(base + path, wait_until="load", timeout=60_000)
                            times.append(round((time.monotonic() - t0) * 1000))
                            rec["status"] = resp.status if resp else None
                        rec["load_ms"] = times
                        rec["nav"] = pg.evaluate(NAV_JS)
                        if name == "home-switcher":
                            pg.click("[data-switch]")
                            pg.wait_for_selector(".side.open .pop", timeout=5000)
                        pg.wait_for_timeout(400)                       # charts draw
                        rec.update(pg.evaluate(CHECK_JS))
                        pg.screenshot(path=str(a.out / f"{name}-{width}.png"), full_page=True)
                        if a.refs and ref:
                            r = a.refs / f"{ref}-{width}.jpg"
                            if r.is_file():
                                shutil.copyfile(r, a.out / f"{name}-{width}.ref.jpg")
                    except Exception as ex:                             # noqa: BLE001
                        rec["error"] = f"{type(ex).__name__}: {str(ex)[:200]}"
                    results.append(rec)
                    print(f'{width:>4} {"E" if eng else " "} {name:<26} {rec.get("status")} {times} '
                          f'side={rec.get("sideways")} cut={len(rec.get("cut") or [])} wide={len(rec.get("wide_tables") or [])}'
                          + (f' ERROR {rec["error"]}' if rec.get("error") else ""), flush=True)
                ctx.close()
        b.close()
    (a.out / "proof.json").write_text(json.dumps(results, indent=2))
    timed = [r for r in results if r["width"] == 1440 and r.get("load_ms")]
    for r in timed:
        r["median_ms"] = statistics.median(r["load_ms"])
    slow = sorted(timed, key=lambda r: -r["median_ms"])[:5]
    print("slowest five (median of the loads, 1440 px):")
    for r in slow:
        print(f'  {r["name"]:<26} {r["median_ms"]:.0f} ms  {r["load_ms"]}')
    rows = []
    for r in results:
        if r["width"] != 1440:
            continue
        cells = []
        for w in (1440, 390):
            mine = f'{r["name"]}-{w}.png'
            ref = f'{r["name"]}-{w}.ref.jpg'
            cells.append(f'<td><a href="{mine}"><img src="{mine}" loading="lazy"></a></td>'
                         + (f'<td><a href="{ref}"><img src="{ref}" loading="lazy"></a></td>' if (a.out / ref).exists() else "<td class=n>no reference screen</td>"))
        rows.append(f'<tr><th colspan=4>{r["name"]} <code>{r["path"]}</code>{" (engineer view)" if r["engineer"] else ""}</th></tr><tr>{"".join(cells)}</tr>')
    (a.out / "index.html").write_text(
        "<!doctype html><meta charset=utf-8><title>datAutonomic · brief X1 screens beside the reference</title>"
        "<style>body{font:14px system-ui;margin:20px}td{vertical-align:top;padding:4px}img{width:340px;border:1px solid #ccc}"
        "th{text-align:left;padding-top:18px}.n{color:#888;width:340px}</style>"
        "<h1>Each page as built (left) beside the reference (right), at 1440 and 390 px</h1><table>" + "".join(rows) + "</table>")
    return 0


if __name__ == "__main__":
    sys.exit(main())
