"""Brief X8, E1: a table whose build fails is tried once more by itself, the second try is told what stopped the
first, and the page gives the recorded reason."""
from __future__ import annotations

import json

import pytest

from pipeline_agent.setup import build as B
from tests.setup.rig import Fresh
from tests.setup.test_setup_conversation import plain

ONCE = '''
import runpy, sys
from pathlib import Path
import json
jd = Path(sys.argv[sys.argv.index("--job-dir") + 1])
req = json.loads((jd / "request.json").read_text())
seen = Path(r"{seen}")
with open(seen, "a") as f:
    f.write(json.dumps([req["pipeline_id"], req.get("first_try") or "", req["prompt"]]) + "\\n")
if req["pipeline_id"] == "trips" and not req.get("first_try"):
    print("FINAL STATUS: FAILED the first try goes wrong")
    raise SystemExit(0)
sys.argv = [r"{agent}", *sys.argv[1:]]
runpy.run_path(r"{agent}", run_name="__main__")
'''


@pytest.fixture
def fresh(tmp_path):
    from tests.setup.rig import DBT_AGENT
    s = Fresh(tmp_path)
    seen, once = tmp_path / "seen.jsonl", tmp_path / "once.py"
    once.write_text(ONCE.format(seen=seen, agent=DBT_AGENT))
    gen = s.svc.jobs.cfg.generator
    s.svc.jobs.cfg.generator = [gen[0], str(once), *gen[2:]]
    s.seen = lambda: [json.loads(x) for x in seen.read_text().splitlines()]
    yield s
    s.stop()


def test_a_build_that_fails_is_tried_once_more_by_itself(fresh):
    fresh.decided()
    build = fresh.build()
    assert build["tables"]["trips"]["status"] == "done", build["tables"]["trips"]
    tries = [x for x in fresh.seen() if x[0] == "trips"]
    assert len(tries) == 2 and not tries[0][1] and "the first try goes wrong" in tries[1][1]
    assert tries[0][2] == tries[1][2]                                # the person's request stays what it was
    again = [r for r in fresh.record() if r["what"] == "Tried again"]
    assert any("Rides" in str(r["value"]) for r in again)            # and it is on record
    # the other table cannot be built at all: two tries, no third, and the page says so
    assert len([x for x in fresh.seen() if x[0] == "bike_list"]) == 2
    assert "I tried it twice." in plain(fresh.get("/setup"))


@pytest.mark.parametrize("error, has", [
    ("The staged pipeline did not pass validation: models: BigQuery (p) does not accept models/moves.sql: Unrecognized name: doe at [3:5]",
     "does not accept models/moves.sql: Unrecognized name: doe at [3:5]"),
    ("The staged pipeline did not pass validation: check one_row_per_id failed: 3 of 40 rows repeat id",
     "check one_row_per_id failed: 3 of 40 rows repeat id"),
    ("Time limit reached (30 min); the process group was stopped.", "")])
def test_the_page_gives_the_reason_that_was_recorded(error, has):
    assert B.reason(error) == has if not has else has in B.reason(error)
