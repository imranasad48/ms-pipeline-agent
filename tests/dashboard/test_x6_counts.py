"""What a page counts and names (brief X6): the Health filters (fault 27) and the storage card (S3)."""
from __future__ import annotations

import re

from pipeline_agent import workspace as W
from pipeline_agent.dashboard import health_data as HD
from pipeline_agent.dashboard.ui import setuppage as SP
from tests.dashboard.test_ui import get, system, visible  # noqa: F401


def _today(s, path) -> int:
    HD.clear_cache()
    return int(re.search(r"Files expected today (\d+)", " ".join(visible(get(s, path)[1]).split())).group(1))


def test_the_counts_on_health_are_those_of_the_chosen_source_and_table(system):  # noqa: F811
    """Fault 27: "Files today" and the checks stayed the same whatever was chosen."""
    s = system
    all_, rides, docks = (_today(s, "/health/ingestion" + q) for q in ("", "?source=rides", "?source=docks"))
    assert rides == 1 and docks == 0 and all_ > rides                  # the docks come once, with no schedule
    page = " ".join(visible(get(s, "/health/storage?pipeline=trips")[1]).split())
    assert "1 of 1" in page or "1 up to date" in page.lower() or "Tables 1" in page, page[:900]


def test_the_storage_card_names_the_datasets_before_the_test(tmp_path):
    """S3: the card printed only the project."""
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="shop", timezone="UTC", git=False)
    names = SP.datasets(ws)
    assert len(names) == len(set(names)) == 6 and all("shop" in n for n in names)
    card = SP._storage_card({}, ws, False, False, False)                # nothing was tested or chosen yet
    assert all(n in card for n in names) and "It uses these datasets" in card
