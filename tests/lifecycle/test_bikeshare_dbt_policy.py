"""The business's treatment policy on a dbt pipeline (brief T2, part 2): the Python pipeline's
policy tests run unchanged on the same pipeline built by dbt (record only, set rows aside by policy
with its bound, block the load)."""
from __future__ import annotations

import sys

import pytest

from tests.lifecycle.test_treatment_policy import (  # noqa: F401
    Sys3,
    test_block_the_load_holds_the_pipeline_until_a_person_decides,
    test_quarantine_adds_the_rule_the_finding_points_at_as_the_policy_setters_decision,
    test_quarantine_beyond_the_largest_share_installs_nothing_and_goes_to_a_person,
    test_record_only_ends_in_the_feed_with_triage_kept_as_evidence_and_no_agent,
)


class DbtSys3(Sys3):
    kind = "dbt"


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = DbtSys3(tmp_path)
    s.agent_ran, s.jobs_seen = False, []
    s.detect()
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
