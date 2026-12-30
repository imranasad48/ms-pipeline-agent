"""The page of one case (cases.py): everything one event led to, with one explanation and one decision."""
from __future__ import annotations

from html import escape as e
from urllib.parse import quote

from ... import plain as P
from . import frame as U
from . import model as M
from . import words as W


def explained(w: M.World, members: list) -> list:
    """What was found out about the case, each thing once: the agent's words, wherever they were said."""
    out = []
    for inc in members:
        said = w.agent_said(inc)[0]
        if said and said not in out:
            out.append(said)
    return out


def closable(w: M.World, members: list) -> list:
    from ...lifecycle import person_can
    from .acts import owned_of
    return [i for i in members if not person_can(i, owned_of(w, str(i["incident_id"])))["close"]]


def render(w: M.World, case_id: str, eng: bool, flash: str = "", flash_error: bool = False) -> str | None:
    members = w.case(case_id)
    if not members:
        return None
    from .home import close_case
    days = sorted({str(i.get("period") or "") for i in members if P.has_period(i.get("period"))})
    open_ = [i for i in members if i.get("status") != "resolved"]
    src = w.source_name(str(members[0].get("source_id") or ""))
    where = src + (f", {W.period_word(days[0])}" if len(days) == 1 else
                   f", {W.period_word(days[0])} to {W.period_word(days[-1])}" if days else "")
    files = sorted({f for i in members for f in files_of(i)})
    facts = [("What happened", (f"One delivery of {src}" if len(days) < 2 else f"{len(days)} deliveries of {src}")
              + f" led to {W.count(len(members), 'finding')}, all of which are listed below."
              + (f" The file{'s are' if len(files) > 1 else ' is'} {', '.join(files[:5])}{f' and {len(files) - 5} more' if len(files) > 5 else ''}."
                 if files else "")),
             ("Where it stands", "everything in it is closed" if not open_ else
              f"{len(open_)} of {len(members)} still open" if len(open_) < len(members) else "open")]
    why = explained(w, members)
    facts += [("What the system found", x) for x in why] or [
        ("What caused it", "Nobody has said yet. The findings below are what was seen, not a cause.")]
    reviews = sorted({str(n["proposal"]["proposal_id"]) for n in w.needs if n.get("proposal")
                      and (n.get("incident") or {}).get("incident_id") in {i["incident_id"] for i in open_}})
    acts = "".join(f'<a class="btn primary" href="/review/{quote(r)}">See the change</a>' for r in reviews)
    can = closable(w, open_)
    if can:
        acts += close_case(case_id, len(can), f"/case/{quote(case_id)}")
    cols = [P.column_of(i["check_id"]) for i in open_ if str(i["check_id"]).startswith("schema.new_column:")]
    if len(cols) > 1:
        from .home import ignore_columns
        acts += ignore_columns(case_id, cols, f"/case/{quote(case_id)}")
    own = len(open_) - len(can)
    said = ("Nothing is left to do here." if not open_ else
            ("A change is offered for it. When it is approved and has held, what it answers closes with it. " if reviews else "")
            + ("One note closes everything that needs no decision of its own. " if can else "")
            + (f"{W.count(own, 'finding')} {'is' if own == 1 else 'are'} owed a decision of {'its' if own == 1 else 'their'} own, on "
               "the page it opens below." if own else ""))
    summary = U.card("In short", "".join(f'<div class="setting"><div><b>{e(k)}</b><div class="sm-note">{e(W.scrub(v))}</div></div></div>'
                                         for k, v in facts))
    todo = U.card("What happens next", f"<p>{e(said)}</p>" + (f'<div class="acts">{acts}</div>' if acts else ""))
    rows = [[U.Raw(f'<a href="/evidence/{quote(str(i["incident_id"]))}">{e(P.name(i["check_id"]))}</a>'), P.seen(i, w.names),
             W.period_word(str(i.get("period"))) if P.has_period(i.get("period")) else "", w.finding_state(i)["word"]] for i in members]
    listed = U.card(f"Everything in this case ({len(members)})", U.table(["What was found", "What was seen", "Delivery", "Where it stands"], rows))
    return U.page("Case", "activity", U.heading("One event, one case", where) + summary + todo + listed, eng, f"/case/{quote(case_id)}",
                  flash=flash, flash_error=flash_error, now=w.now, refresh=True, crumb=[("Activity", "/activity")])


def files_of(inc: dict) -> list:
    from ...lifecycle import _files
    return sorted({f.rsplit("/", 1)[-1] for f in _files(inc) if ":" not in f and "." in f})
