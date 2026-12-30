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


def _leave_out(w, inc: dict, back: str) -> str:
    """Rows of the finding's file to tick, with what each holds (healing/leave_out.py)."""
    from ...healing.leave_out import offer
    from .kit import e
    got = offer(w.paths.manifests, w.paths.data_root, inc, w.paths.restricted)
    if got is None:
        return ""
    from pathlib import Path
    files = "".join(f'<option value="{e(f)}"{" selected" if f == got["file"] else ""}>{e(Path(f).name)}</option>' for f in got["files"])
    ticks = "".join(
        f'<label class="tick"><input type="checkbox" name="row" value="{n}"> Row {n:,}: '
        f'{e(", ".join(f"{k} {v}" for k, v in r.items() if v is not None and str(v) != "")[:220])}</label>' for n, r in got["rows"])
    extra = (f'<label>File <select class="in" name="file">{files}</select></label>'
             + "<p>" + (f"The file has {got['of']:,} row{'' if got['of'] == 1 else 's'}. " if got["of"] is not None else "")
             + "Row 1 is its first record. A line of column names is not counted, so a spreadsheet shows each row one number "
             "higher.</p>" + (f"<p>The rows this is about:</p>{ticks}" if ticks else "")
             + (f"<p>and {got['more']:,} more.</p>" if got["more"] else "")
             + '<label>Rows by number <input class="in" name="rows" placeholder="for example 3, 7-9"></label>')
    return K.ask("Leave out rows", "Choose the rows of this file that should not be in your tables. The change is prepared and tried on "
                 "your data, and shown to you with its proof. Nothing is changed until you approve it. The rows are kept, "
                 "and you can take them in again later.", "/incident-action",
                 {"incident_id": str(inc["incident_id"]), "action": "leave_out"}, back, "Prepare the change",
                 note="Why these rows are wrong (kept with them)", extra=extra)


def person_actions(w, inc: dict, back: str, need: dict | None = None, rows: bool = False) -> str:
    """The buttons, or "" when neither applies. ``need``: the entry of World.needs for it, whose own
    buttons already offer a close or a send-back (then that one is not offered twice). ``rows``: the page of this one
    finding, where the rows of its file can be shown to choose from."""
    from ... import normal as N
    from ...lifecycle import by_person, person_can, person_can_also
    iid = str(inc.get("incident_id") or "")
    owned = owned_of(w, iid)
    if owned is not None and owned.get("occurrence") != inc.get("occurrence"):
        owned = None
    can = {**person_can(inc, owned), **person_can_also(inc, owned)}
    has = {a for a, _ in ((need or {}).get("choices") or [])}
    out = []
    if rows and need is None:                    # a new column found in old data asks nobody; its own page still has both answers
        from ..render import incident_choices
        from .home import need_actions
        both = [c for c in incident_choices(inc) if c[1] == "column"]
        out += [need_actions({"incident": inc, "choices": both, "tables": w.could_take(inc)}, back)] if both else []
    if not can["close"] and not has & {"resolve", "close"}:
        mine, fine = by_person(inc) or owned is not None, N.words(inc)
        out.append(K.ask("Close with a note",
                         "Nothing in your data or your pipelines is changed. It is closed with your name and your note"
                         + ("." if mine else ", and the same finding is not raised again for the same data."
                            + (f" {fine}. The Rules page lists this and can take it back." if fine else "")),
                         "/incident-action", {"incident_id": iid, "action": "close"}, back,
                         "Close it", extra="" if mine else values_asked(inc), note="Why it can be closed (kept in the decision record)",
                         note_required=not mine))
    if str(inc.get("status") or "") == "resolved" and waits_for_word(w, inc):
        out.append(K.ask("This is fine from now on", f"{N.words(inc)}. The same in a later delivery is no finding any more; what goes "
                         "beyond it still is. Nothing in your data is changed. The Rules page lists this and can take it back.",
                         "/incident-action", {"incident_id": iid, "action": "fine"}, back, "Yes, this is fine",
                         extra=values_asked(inc), note="Why (optional)"))
    if not can["send_back"] and "treat" not in has:
        out.append(K.ask("Send back with an instruction",
                         "Say in your words what you want instead. The system looks at it again and comes back with a "
                         "change for you to approve, or tells you why it cannot be done. Nothing changes without you.",
                         "/feed/treat", {"incident_id": iid}, back, "Send it back",
                         note="What you want instead", note_required=True, note_name="instruction"))
    if rows and not can["leave_out"]:
        out.append(_leave_out(w, inc, back))
    if not can["reopen"]:
        out.append(K.ask("Open it again", "It goes back to the open ones, with your name, and waits for you. If closing it had "
                         "made what was seen normal, that is taken back. Nothing in your data or your pipelines is changed.",
                         "/incident-action", {"incident_id": iid, "action": "reopen"}, back, "Open it again",
                         note="Why (kept in the decision record)"))
    return "".join(out)


def waits_for_word(w, inc: dict) -> bool:
    """A closed finding that would be raised again by the next delivery like it, until a person says it is fine."""
    from ... import normal as N
    from ...detection import kinds as KD
    if not N.covers(inc) or not KD.answerable(inc.get("check_id") or ""):
        return False
    said = [r["fine"] for r in N.active(w.root).values() if (r["source"], r["check_id"]) == (inc.get("source_id"), inc.get("check_id"))
            and r.get("fine")]
    return not KD.covered(inc, said)


VALUES_ASKED = 40                    # values of a finding that get a box of their own; one box stands for the rest


def _fine_values(inc: dict) -> list:
    from ... import normal as N
    return list((N.covers(inc) or {}).get("values") or ())


def values_not_listed(inc: dict) -> list:
    return [str(v) for v in _fine_values(inc)[VALUES_ASKED:]]


def values_asked(inc: dict) -> str:
    """The values a finding is about, each with a box: which of them are fine. What is left out is found again."""
    vals = _fine_values(inc)
    if len(vals) < 2:
        return ""
    box = lambda name, value, label: (f'<label style="display:block"><input type="checkbox" name="{name}" value="{K.e(value)}" '     # noqa: E731
                                      f'checked> {K.h(label)}</label>')
    rest = len(vals) - VALUES_ASKED
    return ('<input type="hidden" name="fine_asked" value="1"><p class="muted">These are fine from now on. Untick the ones that '
            "are not: the next check finds them again.</p>" + "".join(box("fine", str(v), str(v)) for v in vals[:VALUES_ASKED])
            + (box("fine_rest", "1", f"and the {rest:,} others") if rest > 0 else ""))
