"""What ended with nothing to change is told with the cause that was found, and one case is one line (brief AC, stages 4
and 7). Invented data."""
from __future__ import annotations

import json

from pipeline_agent import feed as F
from pipeline_agent import state as S
from pipeline_agent.dashboard.ui import home as H

CAUSE = "The shop was shut by a flood that day, so nobody was at the till."


def _closed(root, n=3, pid="p-1", period="2027-03-04", start=0):
    store = S.Store(root / "state" / "incidents.db")
    d = root / "state" / "proposals" / pid
    d.mkdir(parents=True, exist_ok=True)
    (d / "decision.json").write_text(json.dumps({"decision": "NO_CHANGE", "root_cause": CAUSE}))
    for i in range(start, start + n):
        iid = store.insert_incident(pipeline_id="till", source_id="slips", check_id=f"nulls.spike:c{i}", period=period,
                                    severity="warn", status=S.OPEN, fingerprint=f"f{i}{period}", expected={}, observed={}, files=["slips/a.csv"],
                                    reason="seen")
        iid = iid["incident_id"] if isinstance(iid, dict) else iid
        store.transition(iid, S.RESOLVED, "no change needed (the agent found nothing to change)", severity="info",
                         resolution=S.NO_CHANGE, needs_human=0, proposal_id=pid)
    return root / "state" / "incidents.db"


def test_the_cause_that_was_found_comes_first(tmp_path):
    (tmp_path / "state").mkdir()
    x = F.entries(_closed(tmp_path, 1))[0]
    assert "The shop was shut by a flood" in x["why"] and x["found"].startswith("The shop was shut")
    assert H.feed_text(x).startswith("What the system found: The shop was shut by a flood")


def test_what_was_closed_with_one_answer_is_one_line_and_is_marked_seen_as_one(tmp_path):
    (tmp_path / "state").mkdir()
    _closed(tmp_path, 3)
    db = _closed(tmp_path, 2, period="2027-03-05", start=5)
    items = F.entries(db)
    cases = F.cases(items)
    assert len(items) == 5 and sorted(len(c["more"]) for c in cases) == [1, 2]           # another day is another case
    big = max(cases, key=lambda c: len(c["more"]))
    assert all(H.feed_actions(big, "/activity").count(k) == 1 for k in big["keys"]) and len(big["keys"]) == 3
    S.Store(db).acknowledge(big["keys"][:2], "me", "dashboard")
    assert not next(c for c in F.cases(F.entries(db)) if len(c["keys"]) == 3)["acknowledged"]     # new until all of it was seen
    S.Store(db).acknowledge(big["keys"], "me", "dashboard")
    assert next(c for c in F.cases(F.entries(db)) if len(c["keys"]) == 3)["acknowledged"]


def test_without_a_named_cause_it_says_what_it_said(tmp_path):
    (tmp_path / "state").mkdir()
    db = _closed(tmp_path, 1)
    (tmp_path / "state" / "proposals" / "p-1" / "decision.json").unlink()
    x = F.entries(db)[0]
    assert x["found"] == "" and "found nothing to change" in x["why"]
