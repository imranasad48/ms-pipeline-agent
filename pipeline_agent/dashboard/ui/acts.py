"""The two decisions a person can take where they look at an incident (an opened Incidents row and
the Evidence page, brief X2 stage 1 item 4): "Close with a note" and, where it applies, "Send back
with an instruction". Each sends the form the pages already use (/incident-action, /feed/treat) and
is refused by lifecycle.person_can where it does not apply, so a page that shows them and the server
that does them say the same."""
from __future__ import annotations

import json

from . import kit as K


def owned_of(w, iid: str) -> dict | None:
    """What a person decided that makes this occurrence theirs (lifecycle.owned), read only."""
    from ...state import read_only
    try:
        rows = read_only(w.paths.incidents, "SELECT value FROM meta WHERE key=?", (f"owned:{iid}",))
    except Exception:                                       # noqa: BLE001
        return None
    if not rows:
        return None
    try:
        return json.loads(rows[0]["value"])
    except (ValueError, TypeError):
        return None


def person_actions(w, inc: dict, back: str, need: dict | None = None) -> str:
    """The buttons, or "" when neither applies. ``need``: the entry of World.needs for it, whose own
    buttons already offer a close or a send-back (then that one is not offered twice)."""
    from ... import normal as N
    from ...lifecycle import by_person, person_can
    iid = str(inc.get("incident_id") or "")
    owned = owned_of(w, iid)
    if owned is not None and owned.get("occurrence") != inc.get("occurrence"):
        owned = None
    can = person_can(inc, owned)
    has = {a for a, _ in ((need or {}).get("choices") or [])}
    out = []
    if not can["close"] and "resolve" not in has:
        mine = by_person(inc) or owned is not None
        out.append(K.ask("Close with a note",
                         "Nothing in your data or your pipelines is changed. It is closed with your name and your note"
                         + ("." if mine else ", and the same finding is not raised again for the same data."
                            + ((" From now on the file's layout is the expected one" if N.subject(inc.get("check_id") or "") == N.LAYOUT
                                else " From now on this much counts as normal for this check") + "; the Rules page lists it and can "
                               "take it back." if N.moves(inc.get("check_id") or "") else "")),
                         "/incident-action", {"incident_id": iid, "action": "close"}, back,
                         "Close it", note="Why it can be closed (kept in the decision record)",
                         note_required=not mine))
    if not can["send_back"] and "treat" not in has:
        out.append(K.ask("Send back with an instruction",
                         "Say in your words what you want instead. The system looks at it again and comes back with a "
                         "change for you to approve, or tells you why it cannot be done. Nothing changes without you.",
                         "/feed/treat", {"incident_id": iid}, back, "Send it back",
                         note="What you want instead", note_required=True, note_name="instruction"))
    return "".join(out)
