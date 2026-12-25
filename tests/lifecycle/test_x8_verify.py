"""Brief X8, C2: what could only be seen once the fix made the file readable was on the proposal the person approved.
It stays on record for itself; it does not make the approved fix one that "did not work"."""
from __future__ import annotations

import csv
import json

from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_lifecycle import DAY, RENAMED
from tests.lifecycle.test_bikeshare_outcomes import _contract, system  # noqa: F401  (fixture)

MOVED = ["bike_ref", "ride_ref", "dock_from", "dock_to", "started_at", "minutes", "fare"]      # renamed AND in another place


def _agent(settings, case):
    """The new name is accepted where the source is described, so detection reads the file too."""
    _contract(case, lambda raw: next(x for x in raw["sources"] if x["id"] == "rides").update(aliases={"fare_eur": ["fare"]}), "renamed")
    out = case.staging / "agent_out"
    (out / "diagnosis.md").write_text("The rides vendor renamed fare_eur to fare.\n")
    (out / "decision.json").write_text(json.dumps({"decision": "FIX", "root_cause": "column renamed", "attempts": 1,
                                                   "files_changed": ["contracts/trips.yaml"]}))
    return {"ok": True, "error": None}


def _moved_and_renamed(s):
    rows = [{**r, "fare": r["fare_eur"]} for r in s.world.ride_rows(TEST_DAY)]
    with open(s.rides(), "w", newline="") as fh:
        w = csv.DictWriter(fh, MOVED, extrasaction="ignore", delimiter=";")
        w.writeheader()
        w.writerows(rows)


def test_a_right_fix_holds_when_what_it_uncovers_was_on_the_proposal(system):  # noqa: F811
    s = system
    _moved_and_renamed(s)
    s.detect()
    s.agent = _agent
    s.work()
    inc = s.inc(RENAMED)
    assert inc["status"] == "proposal_ready", inc["reason"]
    root = s.svc.settings.proposals_dir / inc["proposal_id"]
    assert "detect:rides:schema.column_order" in json.loads((root / "validation.json").read_text())["surfaced"]
    s.svc.apply_proposal(inc["proposal_id"], channel="test", confirm_redefined=["source:rides"])
    s.work()
    inc = s.inc(RENAMED)
    assert inc["status"] == "resolved", inc["reason"]
    [moved] = s.store.incidents("check_id='schema.column_order' AND period=?", (DAY,))
    assert moved["status"] != "resolved"                                    # still on record, for itself
    [job] = s.store.jobs(kind="verify")
    assert job["result"]["verified"] and "schema.column_order" in job["result"]["detail"]     # and said
    assert not any("did not work" in m for m in s.mails())
