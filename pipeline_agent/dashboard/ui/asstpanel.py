"""The assistant's panel (brief X2, stage 3), built from the .asst parts of datautonomic.css.

``aside(...)`` is in every page's frame (kit.shell), closed; "Ask" in the top bar opens it (app.js),
and its body comes from GET /assistant/body?c=<conversation>. Without a script, "Ask" is a link to
/assistant, a page where the panel is open and its forms post and come back."""
from __future__ import annotations

from urllib.parse import quote

from . import kit as K
from .kit import e, h
from ...assistant import actions as A

HINT = "It answers from your data and prepares actions for you to confirm. It never approves a fix for you."


def suggestions(w) -> list:
    """Four questions written from this workspace's real state."""
    out = ["What needs me today?" if w.needs else "Is everything healthy today?"]
    by_table = {}
    for i in w.open:
        by_table[i.get("pipeline_id")] = by_table.get(i.get("pipeline_id"), 0) + 1
    if by_table:
        pid = max(by_table, key=by_table.get)
        out.append(f"What was found on {w.table_name(w.pipeline_table(pid or ''))}?")
    elif w.tables:
        out.append("Which tables were loaded most recently?")
    if any(not x.get("acknowledged") for x in w.feed):
        out.append("What did the system handle for me?")
    else:
        late = [s for s in w.sources if int((s.get("counts") or {}).get("late") or 0)]
        out.append(f"Why was {late[0]['name']} late?" if late else "Which sources come in every day?")
    try:
        groups = w.business_groups()
    except Exception:                                               # noqa: BLE001
        groups = []
    if groups:
        out.append(f"Which alerts of “{groups[0]['name']}” are open?")
    else:
        out.append("What could I build a new pipeline from?")
    return out[:4]


def _inline(t: str) -> str:
    """Escaped text with **bold** kept (the only mark-up an answer may carry)."""
    import re
    return re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", e(t))


def prose(text: str) -> str:
    """An answer's lines: paragraphs, and "- " lines as a list."""
    out, items = [], []
    for ln in text.split("\n"):
        s = ln.strip()
        if s.startswith(("- ", "* ", "• ")):
            items.append(f"<li>{_inline(s[2:])}</li>")
            continue
        if items:
            out.append(f'<ul class="asl">{"".join(items)}</ul>')
            items = []
        if s:
            out.append(f"<p>{_inline(s)}</p>")
    if items:
        out.append(f'<ul class="asl">{"".join(items)}</ul>')
    return "".join(out)


def _q(x: dict) -> str:
    return f'<div class="q">{h(x.get("text") or "")}</div>'


def _card(conv: str, c: dict, done: dict | None, dismissed: bool) -> str:
    kv = K.kv(c.get("what") or [])
    if done:
        tail = f'<div class="done">{K.icon("ok")}{h(c.get("done") or "Done through the assistant · in the decision record")}</div>'
        if done.get("result"):
            tail += f'<div class="faint">{h(done["result"])}</div>'
    elif dismissed:
        tail = '<div class="faint">Not done: you set it aside.</div>'
    else:
        tail = (f'<form class="bt" method="post" action="/assistant/confirm" data-asst>'
                f'<input type="hidden" name="c" value="{e(conv)}"><input type="hidden" name="card" value="{e(c["card_id"])}">'
                f'<button class="btn sm primary" type="submit" name="do" value="confirm">{h(c.get("confirm") or "Confirm")}</button>'
                f'<button class="btn sm ghost" type="submit" name="do" value="dismiss">Not now</button>'
                + (f'<a class="btn sm ghost" href="{e(c["link"])}">Open its page</a>' if c.get("link") and c["kind"] not in A.OPENS_A_PAGE else "")
                + '</form>')
    return f'<div class="acard" id="card-{e(c["card_id"])}"><div class="t">{h(c.get("title") or "")}</div>{kv}{tail}</div>'


def _a(conv: str, x: dict, cards: list, state: dict) -> str:
    paras = prose(str(x.get("text") or ""))
    ref = "".join(f'<p class="faint">I did not prepare that: {h(why)}'
                  + (f' <a href="{e(link)}">Go to its page</a>' if link else "") + "</p>"
                  for why, link in x.get("refused") or [])
    src = "".join(K.chip(label, "acc", href=page) for label, page in x.get("sources") or [])
    src = f'<div class="src">{src}</div>' if src else ""
    secs = x.get("seconds")
    t = f'<div class="faint" style="font-size:12px">Answered in {secs:.0f} s</div>' if isinstance(secs, (int, float)) else ""
    acts = "".join(_card(conv, c, state.get(("done", c["card_id"])), bool(state.get(("dismissed", c["card_id"])))) for c in cards)
    return f'<div class="a">{paras}{ref}{src}{acts}{t}</div>'


def body(w, conv: str, entries: list) -> str:
    """The panel's body: the thread, or the four suggestions."""
    if not entries:
        sugg = "".join(f'<a href="/assistant?q={quote(s)}" data-ask="{e(s)}">{h(s)}</a>' for s in suggestions(w))
        return (f'<div class="a"><p>Ask about your tables, sources and what the checks found. I answer from your data and '
                f'can prepare an action for you to confirm.</p></div><div class="sugg">{sugg}</div>')
    state = {}
    for x in entries:
        if x.get("type") == "confirmed":
            state[("done", x.get("card_id"))] = x
        elif x.get("type") == "dismissed":
            state[("dismissed", x.get("card_id"))] = True
    out, pending = [], None
    for x in entries:
        if x.get("type") == "question":
            if pending:
                out.append(_a(conv, *pending, state))
                pending = None
            out.append(_q(x))
        elif x.get("type") == "answer":
            if pending:
                out.append(_a(conv, *pending, state))
            pending = (x, [])
        elif x.get("type") == "proposed" and pending:
            pending[1].append(x)
    if pending:
        out.append(_a(conv, *pending, state))
    return "".join(out)


def aside(conv: str = "", inner: str = "", open_: bool = False, back: str = "/") -> str:
    hid = "" if open_ else " hidden"
    return (f'<aside class="asst" id="asst" aria-label="Assistant"{hid} data-c="{e(conv)}">'
            f'<div class="ah">{K.icon("chat")}<span>Assistant</span><span class="sp"></span>'
            f'<a class="iconbtn" href="{e(back)}" id="asst-close" aria-label="Close the assistant">{K.icon("x")}</a></div>'
            f'<div class="ab" id="asst-body" aria-live="polite">{inner}</div>'
            f'<form class="af" method="post" action="/assistant/ask" id="asst-form">'
            f'<input type="hidden" name="c" value="{e(conv)}"><input type="hidden" name="back" value="{e(back)}">'
            f'<div class="box"><textarea name="q" rows="1" placeholder="Ask about your data" aria-label="Your question" '
            f'maxlength="2000" required></textarea>'
            f'<button class="btn sm primary" type="submit" aria-label="Send">{K.icon("send")}</button></div>'
            f'<div class="hint">{h(HINT)}</div></form></aside>')


def ask_button(back: str = "/") -> str:
    return (f'<a class="btn sm primary" href="/assistant?back={quote(back)}" id="ask-open" aria-controls="asst">'
            f'{K.icon("chat")}Ask</a>')


def thinking() -> str:
    return '<div class="think"><span class="spin" aria-hidden="true"></span>Looking at your data…</div>'
