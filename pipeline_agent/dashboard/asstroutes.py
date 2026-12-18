"""The assistant's addresses (brief X2, stage 3), for server.py.

    GET  /assistant            the panel open on a page of its own (also what "Ask" is without a script)
    GET  /assistant/body?c=    {"c", "html"}: the panel's body (the thread, or four suggestions)
    POST /assistant/ask        c, q: one question; {"c", "html"} or 303 back to /assistant
    POST /assistant/confirm    c, card, do=confirm|dismiss: a proposed action, checked again, then run
                               through the page's own function; {"html"} / {"go": address} or 303

An action runs only here, only on a card this conversation proposed, only once."""
from __future__ import annotations

import json
import re

from ..assistant import actions as A
from ..assistant import record as R
from ..assistant import session as S

CONV_RE = re.compile(r"^[0-9a-f]{16}$")
_BOX: dict = {}


def assistant(root) -> S.Assistant:
    a = _BOX.get(str(root))
    if a is None:
        a = _BOX[str(root)] = S.Assistant(root)
    return a


def conv_of(v: str) -> str:
    v = str(v or "")
    return v if CONV_RE.match(v) else S.new_conv()


def _world(paths, fresh: bool = False):
    """The World the pages read. ``fresh``: read again, not from the pages' cache (before an action
    runs); otherwise shared with the pages, so opening the panel never slows the next page."""
    from . import health_data as HD
    from .ui import model as M
    if fresh:
        HD.clear_cache()
    return M.world(paths)


def body(paths, conv: str) -> str:
    from .ui import asstpanel as AP
    entries = R.read(paths.root, conv)
    return AP.body(_world(paths) if not entries else None, conv, entries)   # the World only for the suggestions


def page(paths, query: dict, eng: bool) -> str:
    from .ui import asstpanel as AP
    from .ui import kit as K
    from .ui import serve as UI
    conv = conv_of((query.get("c") or [""])[0])
    back = UI.safe_back({"back": query.get("back") or ["/"]})
    w = _world(paths)
    inner = AP.body(w, conv, R.read(paths.root, conv))
    q = (query.get("q") or [""])[0][:2000]
    flash = (query.get("msg") or [""])[0]
    text = K.card("Assistant", '<div class="bd vstack" style="gap:8px"><p>The assistant is open beside this page. It '
                  'answers from your data and prepares actions for you to confirm; nothing changes until you press '
                  f'Confirm.</p><p><a href="{K.e(back)}">Back to where you were</a></p></div>')
    html = K.shell("Assistant", "", f'<h1 class="h1">Assistant</h1>{text}', eng, K.Ctx.of(w), flash=flash,
                   flash_error="err" in query, asst_open=(conv, inner, True, back))
    if q:
        html = html.replace('aria-label="Your question" maxlength="2000" required></textarea>',
                            f'aria-label="Your question" maxlength="2000" required>{K.e(q)}</textarea>', 1)
    return html


def ask(paths, form: dict, who: str, jobs=None) -> dict:
    conv = conv_of((form.get("c") or [""])[0])
    q = (form.get("q") or [""])[0].strip()
    if not q:
        return {"c": conv, "error": "Type a question first."}
    assistant(paths.root).ask(conv, q, _world(paths), who, jobs)
    return {"c": conv, "html": body(paths, conv)}


def confirm(paths, form: dict, who: str, service=None, jobs=None) -> dict:
    """{"c", "html"} or {"c", "go"} or {"c", "error"}."""
    conv = conv_of((form.get("c") or [""])[0])
    card_id = (form.get("card") or [""])[0]
    do = (form.get("do") or ["confirm"])[0]
    prop, done = R.card(paths.root, conv, card_id)
    if prop is None:
        return {"c": conv, "error": "That action was not prepared in this conversation. Nothing was done."}
    if done is not None:
        return {"c": conv, "error": "That was already done. Nothing more was done."}
    if do == "dismiss":
        R.write(paths.root, {"conv": conv, "type": "dismissed", "card_id": card_id, "by": who, "kind": prop["kind"]})
        return {"c": conv, "html": body(paths, conv)}
    try:
        card = A.check(_world(paths, fresh=True), prop["kind"], prop["args"], jobs)   # again: what was true may not be now
        result = A.run(card, service=service, jobs=jobs, root=paths.root, warehouse=paths.warehouse, actor=who)
    except (A.Refused, SystemExit, ValueError, KeyError) as ex:
        R.write(paths.root, {"conv": conv, "type": "refused", "card_id": card_id, "by": who, "kind": prop["kind"],
                             "why": str(ex)})
        return {"c": conv, "error": f"Not done: {ex}"}
    except Exception as ex:                                                 # noqa: BLE001
        R.write(paths.root, {"conv": conv, "type": "refused", "card_id": card_id, "by": who, "kind": prop["kind"],
                             "why": f"{type(ex).__name__}: {ex}"})
        return {"c": conv, "error": f"Not done: {type(ex).__name__}: {ex}"}
    from . import health_data as HD
    HD.clear_cache()                                    # the next page says what is true after this
    R.write(paths.root, {"conv": conv, "type": "confirmed", "card_id": card_id, "by": who, "kind": card["kind"],
                         "args": card["args"], "title": card["title"], "result": result})
    if card["kind"] == "build_pipeline":
        return {"c": conv, "go": card["link"]}
    return {"c": conv, "html": body(paths, conv)}


def as_json(doc: dict) -> bytes:
    return json.dumps(doc).encode()
