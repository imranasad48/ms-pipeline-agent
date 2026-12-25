"""What a page must not do, checked in Chrome (brief X2, stage 1 items 2 and 3). Shared by
tools/ui_proof.py and tools/ui_clickthrough.py.

    sideways      the page scrolls sideways (px)
    cut           text cut off by its box (ellipsis or hidden overflow)
    wide_tables   a table wider than its box
    wide_boxes    a grid, chart or card wider than the card it sits in (the arrival grid at 90 days)
    wrapped       a button whose words wrap onto a second line
    stacked       buttons of one row drawn one under the other (laptop width only: a phone may
                  wrap a row of buttons by design)
    overlap       two controls drawn over each other
    blank         a control with no words and no icon
    unstyled      a button drawn in the browser's own grey (no part of the design system styles it)
    uneven        rows of one list of the same make whose heights differ widely (a row that broke)
    hollow        a row with a tall empty band between two of its own lines (a part that grew empty)
    broken_words  a word broken in the middle onto two lines ("Confirme / d"; brief X3, 1.6)
    dangling      a label that ends without its value ("ready since", "Owner:" with nothing after)
    internal      an everyday page that shows an exception's name or the system's own words (brief X7, 4.1):
                  "SourceError: ...", "triage: the unpatched pipeline ..."

``LAYOUT_JS`` returns {kind: [...]}; ``faults(result, width)`` gives the list a run fails on.
"""
from __future__ import annotations

LAYOUT_JS = r"""(width) => {
  const vw = document.documentElement.clientWidth;
  const out = {sideways: Math.max(0, document.documentElement.scrollWidth - vw), cut: [], wide_tables: [], wide_boxes: [],
               wrapped: [], stacked: [], overlap: [], blank: [], unstyled: [], uneven: [], hollow: [], off_screen: [],
               broken_words: [], dangling: [], internal: []};
  const probe = document.createElement('button'); document.body.appendChild(probe);
  const ua = getComputedStyle(probe); const uaBg = ua.backgroundColor, uaBorder = ua.borderTopStyle + ua.borderTopColor; probe.remove();
  // the everyday view only: the engineer view may show what was recorded; a person's own words are theirs
  if (document.body.dataset.view !== 'engineer') {
    const raw = /\b[A-Z][A-Za-z]*(?:Error|Exception)\b|\b[Tt]riage\b|\bunpatched\b|\bheal job\b|\bapprovable\b|\bcounterfactual\b|\(columns: |\bTraceback\b|\b(?:FAILED_VALIDATION|READY_FOR_APPROVAL)\b/;
    const walk = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
    for (let n = walk.nextNode(); n; n = walk.nextNode()) {
      const p = n.parentElement;
      if (!p || p.closest('script, style, textarea, [data-own-words]') || !raw.test(n.nodeValue)) continue;
      out.internal.push({text: n.nodeValue.trim().slice(0, 120)}) }
  }
  const seen = new Set();
  function where(el){ let s = el.tagName.toLowerCase(); if (el.id) s += '#' + el.id;
    if (el.className && typeof el.className === 'string') s += '.' + el.className.trim().split(/\s+/).slice(0,2).join('.'); return s }
  function visible(el){ const r = el.getBoundingClientRect(); const cs = getComputedStyle(el);
    return r.width > 0 && r.height > 0 && cs.visibility !== 'hidden' && cs.display !== 'none' && !el.closest('[hidden]') }
  function closedAway(el){ return !!el.closest('details:not([open]) > :not(summary)') }
  function inScroller(el){ for (let p = el.parentElement; p; p = p.parentElement){ const o = getComputedStyle(p).overflowX; if (o === 'auto' || o === 'scroll') return true } return false }
  // text shortened ON PURPOSE with an ellipsis whose whole is in a title on it or its control (brief X4,
  // 4.6: the workspace button) is not cut off: the person sees all of it on hover and in its menu
  function fullElsewhere(el, text){ const t = el.closest('[title]'); return !!t && (t.getAttribute('title') || '').includes(text) }
  const scope = document.querySelectorAll('main *, .side *, .top *, .asst *');
  for (const el of scope) {
    if (!visible(el) || closedAway(el)) continue;
    const cs = getComputedStyle(el);
    const text = (el.innerText || '').trim();
    if (text && (cs.textOverflow === 'ellipsis' || cs.overflowX === 'hidden' || cs.overflow === 'hidden')
        && el.scrollWidth > el.clientWidth + 1 && !['svg','canvas','i','textarea'].includes(el.tagName.toLowerCase())
        && !(cs.textOverflow === 'ellipsis' && fullElsewhere(el, text))) {
      const k = where(el) + text.slice(0, 40); if (!seen.has(k)) { seen.add(k); out.cut.push({el: where(el), text: text.slice(0, 80), over: el.scrollWidth - el.clientWidth}) }
    }
    if (el.tagName === 'TABLE' && el.parentElement && el.scrollWidth > el.parentElement.clientWidth + 1)
      out.wide_tables.push({el: where(el.parentElement), over: el.scrollWidth - el.parentElement.clientWidth});
    const r = el.getBoundingClientRect();
    if (r.right > vw + 1 && !inScroller(el) && text && el.children.length === 0)
      out.off_screen.push({el: where(el), text: text.slice(0, 60), right: Math.round(r.right)});
  }
  // a box wider than the card it is in (grids, charts, the map)
  for (const card of document.querySelectorAll('main .card')) {
    if (!visible(card) || closedAway(card)) continue;
    const cr = card.getBoundingClientRect();
    for (const el of card.querySelectorAll('.hm, .chartbox, .cg, .erd, svg.map, .grid, .tw')) {
      if (!visible(el) || inScroller(el.parentElement || el) && !el.classList.contains('tw')) continue;
      const r = el.getBoundingClientRect();
      if (r.right > cr.right + 1 || el.scrollWidth > el.clientWidth + 1)
        out.wide_boxes.push({el: where(el), card: (card.querySelector('h2') || {}).innerText || '', over: Math.round(Math.max(r.right - cr.right, el.scrollWidth - el.clientWidth))});
    }
  }
  // controls
  const ctl = [...document.querySelectorAll('main .btn, main button, main a.chip, main select, main input:not([type=hidden]), main summary.btn, .top .btn, .top .iconbtn, .top .pill, .asst .btn, .asst button')]
              .filter(el => visible(el) && !closedAway(el));
  for (const el of ctl) {
    const isBtn = el.matches('.btn, button, summary.btn, a.chip');
    if (!isBtn) continue;
    const txt = (el.innerText || '').trim();
    const ecs = getComputedStyle(el);
    if (el.matches('button') && ecs.backgroundColor === uaBg && (ecs.borderTopStyle + ecs.borderTopColor) === uaBorder)
      out.unstyled.push({el: where(el), text: txt.slice(0, 40)});
    if (!txt && !el.querySelector('svg, img') && !el.getAttribute('aria-label'))
      out.blank.push({el: where(el), w: Math.round(el.getBoundingClientRect().width)});
    // the words on more than one line: the line boxes of its own text
    if (txt) {
      const tops = [];
      const tw = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
      for (let t = tw.nextNode(); t; t = tw.nextNode()) {
        if (!t.textContent.trim()) continue;
        const rg = document.createRange(); rg.selectNodeContents(t);
        for (const q of rg.getClientRects()) if (q.width > 1 && q.height > 4) tops.push(q.top);
      }
      const fs = parseFloat(getComputedStyle(el).fontSize) || 14;
      if (tops.length > 1 && Math.max(...tops) - Math.min(...tops) > fs * 0.8)
        out.wrapped.push({el: where(el), text: txt.slice(0, 50), h: Math.round(el.getBoundingClientRect().height)});
    }
  }
  // two controls over each other (neither inside the other)
  const boxes = ctl.map(el => [el, el.getBoundingClientRect()]);
  for (let i = 0; i < boxes.length; i++) for (let j = i + 1; j < boxes.length; j++) {
    const [a, ra] = boxes[i], [b, rb] = boxes[j];
    if (a.contains(b) || b.contains(a)) continue;
    const w = Math.min(ra.right, rb.right) - Math.max(ra.left, rb.left), h = Math.min(ra.bottom, rb.bottom) - Math.max(ra.top, rb.top);
    if (w > 2 && h > 2) out.overlap.push({a: where(a) + ' ' + (a.innerText || '').trim().slice(0, 24), b: where(b) + ' ' + (b.innerText || '').trim().slice(0, 24)});
  }
  // buttons of one row drawn one under the other (laptop width): the buttons that belong to one
  // line of a list or a heading, grouped by that line
  if (width >= 1000) {
    const groups = new Map();
    for (const el of ctl) {
      if (!el.matches('.btn, button, summary.btn')) continue;
      const host = el.closest('.row, tr, .head .act, .need, .bt, .ah, .hd, .ft');
      if (!host || el.closest('.pop, .askbox, .more, .acard dl')) continue;
      if (!groups.has(host)) groups.set(host, []);
      groups.get(host).push(el);
    }
    for (const [host, els] of groups) {
      if (els.length < 2) continue;
      const rs = els.map(e => e.getBoundingClientRect());
      for (let i = 1; i < rs.length; i++) {
        const prev = rs[i - 1], cur = rs[i];
        if (cur.top >= prev.bottom - 2 && Math.abs(cur.left - prev.left) < prev.width) {
          out.stacked.push({host: where(host), text: (host.innerText || '').trim().slice(0, 50), buttons: els.map(e => (e.innerText || '').trim().slice(0, 20))}); break }
      }
    }
  }
  // a row with a tall empty band between two of its own lines: the vertical extents of its words and
  // drawn things, merged; a gap between two of them far taller than a row's own spacing
  for (const r of document.querySelectorAll('main .row')) {
    if (!visible(r) || closedAway(r)) continue;
    const spans = [];
    const tw = document.createTreeWalker(r, NodeFilter.SHOW_TEXT);
    for (let t = tw.nextNode(); t; t = tw.nextNode()) {
      if (!t.textContent.trim() || !visible(t.parentElement)) continue;
      const rg = document.createRange(); rg.selectNodeContents(t);
      for (const q of rg.getClientRects()) if (q.width > 1 && q.height > 4) spans.push([q.top, q.bottom]) }
    for (const el of r.querySelectorAll('svg, img, canvas, input, textarea, select, button, .btn, .chip, .dot'))
      if (visible(el)) { const q = el.getBoundingClientRect(); if (q.height > 2) spans.push([q.top, q.bottom]) }
    spans.sort((a, b) => a[0] - b[0]);
    let end = null, worst = 0;
    for (const [t, b] of spans) { if (end !== null && t - end > worst) worst = t - end; end = end === null ? b : Math.max(end, b) }
    const fs = parseFloat(getComputedStyle(r).fontSize) || 14;
    if (worst > Math.max(48, fs * 3.5)) out.hollow.push({el: where(r), text: (r.innerText || '').trim().slice(0, 60), gap: Math.round(worst)});
  }
  // rows of one list, of the same make, of very different heights
  for (const list of document.querySelectorAll('main .rows')) {
    if (!visible(list) || closedAway(list)) continue;
    const shape = r => [...r.children].map(c => c.className).join('|') + (r.querySelector('.sub') ? '+sub' : '');
    const by = new Map();
    for (const r of list.querySelectorAll(':scope > .row, :scope > details > summary.row')) {
      if (!visible(r)) continue; const k = shape(r); if (!by.has(k)) by.set(k, []); by.get(k).push(r) }
    for (const [k, rs] of by) {
      if (rs.length < 3) continue;
      const hs = rs.map(r => r.getBoundingClientRect().height).sort((x, y) => x - y), med = hs[Math.floor(hs.length / 2)];
      for (const r of rs) { const hh = r.getBoundingClientRect().height;
        if (hh > med * 1.8 && hh - med > 30) { out.uneven.push({list: where(list.parentElement || list), text: (r.innerText || '').trim().slice(0, 60), h: Math.round(hh), median: Math.round(med)}); break } }
    }
  }
  // a word broken in the middle onto two lines: its letters lie on line boxes with different tops
  // (a hyphen or a soft hyphen is a break by design; ids and addresses are not words)
  let budget = 6000;
  const words = document.createTreeWalker(document.querySelector('main') || document.body, NodeFilter.SHOW_TEXT);
  for (let t = words.nextNode(); t && budget > 0; t = words.nextNode()) {
    const host = t.parentElement;
    if (!host || !visible(host) || closedAway(host) || host.closest('code, pre, .mono, .code, svg, script, style, textarea, .diff')) continue;
    const re = /[A-Za-z][a-z]{3,}/g; let m;
    while ((m = re.exec(t.textContent)) && budget-- > 0) {
      const rg = document.createRange(); rg.setStart(t, m.index); rg.setEnd(t, m.index + m[0].length);
      const rs = [...rg.getClientRects()].filter(q => q.width > 0.5);
      if (rs.length > 1 && Math.max(...rs.map(q => q.top)) - Math.min(...rs.map(q => q.top)) > 4) {
        out.broken_words.push({el: where(host), word: m[0], text: (host.innerText || '').trim().slice(0, 60)}); break }
    }
  }
  // a label that ends without its value: a block whose own words end on "since", "at", "by", ... or a colon
  // (a lone dash is a value: "nothing"; a label ending on a colon whose value is the next block is whole)
  const ends = /(?:^|\s)(since|until|at|as of|last|due|by)\s*$|\w\s*[:·–—]\s*$/i;
  const blocks = document.querySelectorAll('main p, main li, main td, main dd, main .sub, main .ttl, main .muted, main .q, main .kv div, main .need, main .row');
  for (const el of blocks) {
    if (!visible(el) || closedAway(el) || el.closest('form, label, .askbox, .pop, code, pre')) continue;
    const txt = (el.innerText || '').replace(/\s+/g, ' ').trim();
    if (!txt || txt.length > 400 || el.querySelector('input, select, textarea, button')) continue;
    const nx = el.nextElementSibling;
    // a label with its value in the next block or cell is whole: "Owner:" then the name; a column named
    // "Loaded at" in one cell and its value in the next
    if ((/:\s*$/.test(txt) || el.matches('td, th')) && nx && visible(nx) && (nx.innerText || '').trim()) continue;
    if (ends.test(txt)) out.dangling.push({el: where(el), text: txt.slice(-60)});
  }
  out.off_screen = out.off_screen.slice(0, 10);
  for (const k of ['overlap', 'wrapped', 'stacked', 'blank', 'unstyled', 'uneven', 'hollow', 'cut', 'wide_boxes', 'broken_words', 'dangling']) out[k] = out[k].slice(0, 12);
  return out;
}"""

FAULT_KINDS = ("cut", "wide_tables", "wide_boxes", "wrapped", "stacked", "overlap", "blank", "unstyled", "uneven",
               "hollow", "broken_words", "dangling", "internal")


def faults(res: dict) -> list:
    """The faults a run fails on, as short strings."""
    out = []
    if res.get("sideways"):
        out.append(f"scrolls sideways by {res['sideways']} px")
    for k in FAULT_KINDS:
        for x in res.get(k) or []:
            out.append(f"{k}: {x}")
    return out


# ------------------------------------------------------------------ sentences against the state (brief X8, B3)
def untrue(text: str, tables: list) -> list:
    """The sentences of a page (what a person reads of it) that the state of the loads contradicts.
    ``tables``: [{"name", "last_load": the status of the table's latest load, "pending": are new files of it
    here that no finished load has read}]. [] = nothing on the page is untrue in these respects."""
    import re
    behind = [t["name"] for t in tables if t["last_load"] == "failed" or t["pending"]]
    failed = [t["name"] for t in tables if t["last_load"] == "failed"]
    out = []

    def said(pattern, why):
        for m in re.finditer(pattern, text, re.I):
            out.append(f"“{text[max(0, m.start() - 30):m.end() + 30].strip()}”: {why}")
    if behind:
        said(r"\ball (?:\d+ )?(?:your )?tables are up to date|the one table is up to date|\ball up to date|every table is up to date",
             f"{', '.join(behind)} does not hold the newest files")
        n = len(tables)
        for m in re.finditer(r"\b(\d+) of (\d+) tables(?: are)? up to date", text, re.I):
            if int(m.group(1)) > n - len(behind):
                out.append(f"“{m.group(0)}”: only {n - len(behind)} are")
    if failed:
        said(r"keep loading as before", f"the last load of {', '.join(failed)} failed")
        said(r"(?:was|were|is) loaded as delivered", f"the last load of {', '.join(failed)} failed")
        said(r"delivered again correctly", "no file was delivered again")
    return out
