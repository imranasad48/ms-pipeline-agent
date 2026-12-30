"""Test loads that run side by side never write into one another's area, and none is left behind (brief AC, stage 6)."""
from __future__ import annotations

from pathlib import Path

from pipeline_agent.healing.checks import scope_of


def test_every_table_of_a_proposal_has_test_areas_of_its_own():
    work = Path("/w/state/proposals/p-1/work")
    names = [scope_of(work, "patched"), scope_of(work / "table_a", "patched"), scope_of(work / "table_b", "patched"),
             scope_of(work / "table_a", "baseline"), scope_of(Path("/w/state/proposals/p-2/work") / "table_a", "patched")]
    assert len(set(names)) == 5
    assert all(n.startswith("p-1__") for n in names[:4]) and names[4].startswith("p-2__")      # removed with their proposal


def test_a_folder_that_is_no_part_of_a_proposal_keeps_its_name():
    assert scope_of(Path("/w/state/proposals/_columns/x-1/work"), "load") == "x-1__load"
    assert scope_of(Path("/w/job-7/tries"), "load") == "job-7__load"
