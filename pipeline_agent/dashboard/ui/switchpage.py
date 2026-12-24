"""The page shown while workspaces are switched (D11; reference: switching.html).

Served first by the service that is being stopped, then by the switcher (pipeline_agent/switcher.py)
on the same address, then by the new service: each renders it from the same record. The page
asks /switch/status every 1.5 s and moves to Home once the new workspace's service answers.
Self-contained: the design system's stylesheet and the logo, no other script.
"""
from __future__ import annotations

import datetime as dt
from html import escape as e

from . import kit as K

CHECK = '<svg class="i" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12.5 4.5 4.5L19 7.5"/></svg>'


def _secs(a, b=None) -> float | None:
    try:
        x = dt.datetime.fromisoformat(a)
        y = dt.datetime.fromisoformat(b) if b else dt.datetime.now()
        return max(0.0, (y - x).total_seconds())
    except (TypeError, ValueError):
        return None


def _took(s: float) -> str:
    """Seconds as a person says them: "40 s", "3 min", "1 h 5 min"."""
    s = max(0, round(s))
    if s < 90:
        return f"{s} s"
    m = round(s / 60)
    return f"{m} min" if m < 60 else f"{m // 60} h {m % 60} min"


def _waiting(items: list) -> str:
    """Each load the switch waits for: what it is, how long it has run, what is left as far as is known."""
    out = []
    for x in items or []:
        left = x.get("left_s")
        said = ("no estimate yet" if left is None else
                f"about {_took(left)} left" if left >= 5 else f"longer than usual (usually {_took(x['usual_s'])})" if left < -15 else "nearly done")
        run = f"loading for {_took(x['for_s'])}, " if x.get("for_s") is not None else "about to start, "
        out.append(f'<div class="ln" data-load style="padding-left:28px"><span>{e(x["name"])}</span>'
                   f'<span class="faint" style="margin-left:auto">{e(run + said)}</span></div>')
    return "".join(out)


def lines(doc: dict) -> str:
    from ...switcher import EXPECT
    out = []
    for s in doc.get("steps") or []:
        st = s.get("state")
        if st in ("done", "skip"):
            took = _secs(s.get("started"), s.get("ended"))
            out.append(f'<div class="ln"><span style="color:var(--ok)">{CHECK}</span>{e(s.get("done_label") or s["label"])}'
                       + (f'<span class="faint" style="margin-left:auto">{took:.0f} s</span>' if took is not None and st == "done" else "")
                       + "</div>")
        elif st == "run":
            exp = round(s.get("usual_s") or EXPECT.get(s["key"]) or 0)
            so_far = _secs(s.get("started")) or 0
            if s.get("waiting"):                                # what it is really waiting for, each load with its own estimate
                out.append(f'<div class="ln"><span class="spin"></span>{e(s["label"])}</div>' + _waiting(s["waiting"]))
                continue
            out.append(f'<div class="ln"><span class="spin"></span>{e(s["label"])}'
                       + (f'<span class="faint" style="margin-left:auto">{_took(so_far)} so far, usually about {exp} s</span>' if exp and exp >= 10 else "")
                       + "</div>")
        elif st == "fail":
            out.append(f'<div class="ln" style="color:var(--bad)"><span class="dot bad"></span>{e(s["label"])}: did not work</div>')
        else:
            out.append(f'<div class="ln todo"><span class="dot"></span>{e(s["label"])}</div>')
    return "".join(out)


def pct(doc: dict) -> int:
    from ...switcher import EXPECT
    steps = doc.get("steps") or []

    def usual(s):
        """What a step takes: stopping also waits for the loads that run, as long as they are expected to."""
        base = s.get("usual_s") or EXPECT.get(s["key"], 10)
        if not s.get("waiting"):
            return base
        return base + (_secs(s.get("started")) or 0) + max([max(0.0, x.get("left_s") or 30.0) for x in s["waiting"]])
    total = sum(usual(s) for s in steps) or 1
    got = 0.0
    for s in steps:
        exp = usual(s)
        if s.get("state") in ("done", "skip", "fail"):
            got += exp
        elif s.get("state") == "run":
            got += min(exp * 0.95, _secs(s.get("started")) or 0)
    return 100 if doc.get("done") else int(100 * got / total)


def status(doc: dict | None, served_by: str, workspace: str = "") -> dict:
    """What the page asks for: who answers, the steps as html, how far, and where Home is."""
    doc = doc or {}
    return {"served_by": served_by, "workspace": workspace, "done": bool(doc.get("done")), "error": doc.get("error") or "",
            "home": doc.get("home") or "", "html": lines(doc), "pct": pct(doc), "reverted": bool(doc.get("reverted")),
            "can_cancel": bool(doc.get("can_cancel")) and not doc.get("done"), "cancelled": bool(doc.get("cancelled"))}


JS = """<script>
(function(){
var box=document.getElementById('steps'),bar=document.getElementById('bar'),err=document.getElementById('err');
function tick(){fetch('/switch/status',{cache:'no-store'}).then(function(r){return r.json()}).then(function(s){
  box.innerHTML=s.html;bar.style.width=s.pct+'%';
  document.getElementById('cancel').hidden=!s.can_cancel;
  if(s.error){err.hidden=false;err.querySelector('span').textContent=s.error}
  if(s.done&&s.served_by==='service'&&s.workspace===s.home){
    if(!s.error&&!s.cancelled){location.href='/';return}
    document.getElementById('home').hidden=false;return}
  setTimeout(tick,1500)}).catch(function(){setTimeout(tick,1500)})}
setTimeout(tick,800);
})();
</script>"""


def render(doc: dict) -> str:
    """The whole page (light, like the reference)."""
    frm, to = doc.get("from") or "this workspace", doc.get("to") or "the other workspace"
    title = f"Switching to {to}" if doc else "Switching workspace"
    kept = (f"{e(frm)} is removed once {e(to)} runs, as you chose; its data folder is not touched." if doc.get("discard") else
            f"{e(frm)} keeps its data and its history; it is only stopped.")
    return ('<!doctype html><html lang="en" data-mode="light"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            f'<title>{e(title)} · datAutonomic</title><link rel="stylesheet" href="/static/datautonomic.css"></head>'
            f'<body><div class="center"><div class="prog"><div class="brand" style="padding:0">{K.MARK}'
            '<span class="word">dat<b>A</b>utonomic</span></div>'
            f'<div><h1 style="font-size:26px;font-weight:650;letter-spacing:-.03em">{e(title)}</h1>'
            '<p class="muted" style="margin-top:6px">One workspace runs at a time on this computer. '
            'This takes about a minute, and longer when a load is running: it is let finish first.</p></div>'
            f'<div class="card"><div class="bd" id="steps" style="display:flex;flex-direction:column;gap:14px">{lines(doc)}</div>'
            f'<div class="ft"><div class="meter" style="flex:1"><i id="bar" style="width:{pct(doc)}%"></i></div></div></div>'
            '<div class="note bad" id="err" hidden><b>It did not work.</b> <span></span></div>'
            '<p id="home" hidden><a class="btn primary" href="/">Open Home</a></p>'
            f'<form method="post" action="/switch/cancel" id="cancel"{"" if doc.get("can_cancel") and not doc.get("done") else " hidden"}>'
            '<button class="btn" type="submit">Cancel the switch</button> '
            f'<span class="faint" style="font-size:12.5px">Nothing has been stopped yet; {e(frm)} goes on.</span></form>'
            f'<p class="faint" style="font-size:12.5px">Opening {e(to)} also runs the loads that came due while it was closed. '
            'Switching back waits until they are done.</p>'
            '<p class="faint" style="font-size:12.5px">You can leave this page open. ' + kept + '</p></div></div>' + JS + "</body></html>")
