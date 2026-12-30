"""Brief AC, stage 5: how a source is delivered stands on its page, and its owner can say there that it is otherwise."""
from __future__ import annotations

import html
import re

from pipeline_agent.detection import kinds as K
from tests.dashboard.test_ui import get, post, system, visible      # noqa: F401  (fixture)


def page(s) -> str:
    code, text = get(s, "/data/in/rides")
    assert code == 200, text[:300]
    return html.unescape(text)


def test_the_page_of_a_source_says_how_it_is_delivered_and_offers_to_say_otherwise(system):
    s = system
    text = page(s)
    assert "How it is delivered" in text and "ledger/rides_{YYYY}{MM}{DD}.csv" in text
    assert "This is not right any more" in visible(text) and 'action="/source-says"' in text
    before = (s.ws.root / "contracts" / "trips.yaml").read_text()
    _, _, said, bad, _ = post(s, "/source-says", source_id="rides", pattern="ledger/rides_{YYYY}{MM}{DD}.csv", back="/data/in/rides")
    assert bad and "Nothing was changed" in said and "nothing is different" in said
    _, _, said, bad, _ = post(s, "/source-says", source_id="rides", pattern="ledger/rides_{DAY}.csv", back="/data/in/rides")
    assert bad and "Nothing was changed" in said and not re.search(r"Traceback|Error\b", said)
    _, _, said, bad, _ = post(s, "/source-says", source_id="rides", pattern="ledger/rides_{YYYY}{MM}{DD}.csv", zone="Europe/Paris",
                              back="/data/in/rides")
    assert not bad and "shown to you for approval" in said, said
    assert (s.ws.root / "contracts" / "trips.yaml").read_text() == before       # nothing changes before the approval
    s.work()
    assert not getattr(s, "agent_ran", False)                                   # the owner's word needs no agent


def test_a_finding_of_a_kind_no_check_raises_any_more_says_where_it_goes_on():
    old = [k for k, v in K.KINDS.items() if v.retired]
    assert old and all(K.KINDS[k].retired in K.KINDS for k in old)
    for k in old:
        assert "told anew" in K.told_anew(f"{k}:x", {f"{K.KINDS[k].retired}:y"})
        assert K.told_anew(f"{k}:x", {"volume.low"}) == ""                      # really gone: said as before
    assert K.told_anew("volume.low", {"schema.columns_changed"}) == ""
